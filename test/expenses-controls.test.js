'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const crypto = require('node:crypto');
const classificationReview = require('../modules/expense-classification-review');

const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'sanki-expenses-'));
process.env.DATA_PATH = path.join(tempDir, 'data.json');
const { router, summaryForPL, createTelegramPersonalExpense, createTelegramPersonalReceipt, createTelegramBusinessPaidExpense, telegramBusinessCategories, telegramExpense, telegramApproveExpense, telegramRecordPayment, telegramRecordProvisionalPayment, telegramPayingAccounts, telegramRejectExpense, telegramRecordTransfer, telegramRecordNamitaTransfer, telegramApi, parseBankStatementFile, parseBankStatementText, parseBankStatementUpload, applyFinalizedOpeningVendorPayables, applyFinalizedInternalTransfers, applyFinalizedCompositeLinks, applyFinalizedConfirmedMatches, applyEx00122CashPaymentCorrection, applyMissingPerfumeSale, applyHistoricalPaytmSettlementSummary, applyOwnerConfirmedAxis3645Cases, applyKaluFlowersFruitsVendorMerge, applyArunJiiVendorMerge, applyShayamMondalVendorMerge, applyEx00120ExactBankAmountCorrection, applyStrictReconciliationIdentityPolicy, applyBalancedDateAmountReconciliationPolicy, applyOwnerRequestedKaluPaymentRemovals } = require('../modules/expenses');
const { applyFinalizedBankTruth, mergeActiveBankReconciliationDrafts, extendPendingDraftThroughFinalizedCoverage, bankFinalizationImportPlan, restoreApprovalTrimmedDraft, validateApprovalTrimmedDraftExternalRows, createBankReconciliationDraft, applyIndus8181TransferDateCorrection, applyIndus8181Sep15DebitDateCorrection, applyIndus8181Sep15OmDateCorrection, applyIndus8181Sep16DebitDateCorrection, applyIndus8181Sep16SanviDateCorrection, applyIndus8181Sep16PersonalExpenseCorrection, applyIndus8181Sep18DebitDateCorrection, applyReviewedBankDates, indiaDisplayTimestamp } = require('../modules/expenses');
const { indiaBusinessDate, applySep11PrashantReimbursementDateCorrection } = require('../modules/expenses');
const { applyAxisArshpreetReimbursementDuplicateRepair } = require('../modules/expenses');
const { applyEx01931ContractAdvanceRepair } = require('../modules/expenses');
const { applyArshpreetSep01SalaryAdvanceRepair } = require('../modules/expenses');
const { applyUmairSep13GroupedAdvanceCorrection } = require('../modules/expenses');
const { applyIcici0992Sep06ReversalRepair } = require('../modules/expenses');
const { applyIcici0992HotelIncomeBulkUndo } = require('../modules/expenses');
const { applyCashCounterMissingEntries } = require('../modules/expenses');
const { applyAxis3448PaytmBankTruthSettlements } = require('../modules/expenses');
const { stagePaytmSettlementsFromAxisDraft } = require('../modules/expenses');
const { bankReversalPairCandidates } = require('../modules/expenses');
const XLSX = require('xlsx');
const isolatedExpenseStore = path.join(tempDir, 'expenses.json');
if (!fs.existsSync(isolatedExpenseStore)) fs.writeFileSync(isolatedExpenseStore, '{}');

test('TR-00124 is preserved and linked to an Arshpreet salary advance instead of the imprest ledger',()=>{
  const transfer={id:'TR-00124',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Axis Bank 3448',toAccount:'Arshpreet 1919',date:'2026-09-01',amount:10000,classification:'internal_transfer',proof:'/salary-advance-10000.jpg',proofs:['/salary-advance-10000.jpg'],note:'Bank transfer',createdBy:'prashant',createdAt:'2026-09-01T10:00:00.000Z'};
  const store={transfers:[transfer],oneTimeMigrations:{},auditLog:[],auditSeq:0};
  const salary={employees:{EMP1:{id:'EMP1',name:'Arshpreet Singh Arora'}},advances:{'ADV-00053':{id:'ADV-00053',empId:'EMP1',employeeName:'Arshpreet Singh Arora',amount:14000,date:'2026-09-12',recoveries:[]}},advanceSeq:53,advanceAudit:[],oneTimeMigrations:{}};
  const result=applyArshpreetSep01SalaryAdvanceRepair(store,salary);
  assert.equal(result.expensesChanged,true);assert.equal(result.salaryChanged,true);
  assert.equal(transfer.classification,'salary_advance_funding');assert.equal(transfer.salaryAdvanceId,'ADV-00054');assert.equal(transfer.employeeId,'EMP1');
  const advance=salary.advances['ADV-00054'];assert.equal(advance.amount,10000);assert.equal(advance.date,'2026-09-01');assert.equal(advance.account,'Axis Bank 3448');assert.equal(advance.fundingTransferId,'TR-00124');assert.equal(advance.fundingToAccount,'Arshpreet 1919');assert.deepEqual(advance.recoveries,[]);assert.equal(advance.proof,'/salary-advance-10000.jpg');
  assert.ok(salary.advanceAudit.some(event=>event.action==='TRANSFER_RECLASSIFIED_AS_ADVANCE'&&event.advanceId===advance.id));assert.ok(store.auditLog.some(event=>event.action==='TRANSFER_RECLASSIFIED_AS_SALARY_ADVANCE'&&event.subjectId==='TR-00124'));
  assert.deepEqual(applyArshpreetSep01SalaryAdvanceRepair(store,salary),{expensesChanged:false,salaryChanged:false},'the repair is idempotent');
});

test('Umair ADV-00033 retains 10000 and groups its 2000 + 2000 + 6000 bank debits',()=>{
  const draftId='BRD-UMAIR-0992-GROUP',priorKey='correct-umair-adv-00033-to-6000-and-link-0992-v1',expenses={oneTimeMigrations:{[priorKey]:{result:'corrected_and_linked'}},auditLog:[],auditSeq:0,bankDateOverrides:{'ADV-00033':{bankReference:'662260714728'}},bankReconciliationApprovals:{APPROVAL:{id:'APPROVAL',draftId,status:'pending'}},bankReconciliationDrafts:{[draftId]:{id:draftId,nature:'PERSONAL',account:'ICICI Bank 0992',transactions:[{date:'2026-09-13',reference:'662286249570',debit:2000,credit:0},{date:'2026-09-13',reference:'662293611445',debit:2000,credit:0},{date:'2026-09-13',reference:'662260714728',debit:6000,credit:0}],resolutions:{'bank-2':{action:'link_existing',appId:'ADV-00033'}}}}},salary={oneTimeMigrations:{[priorKey]:{beforeRecoveries:[{ym:'2026-09',amount:10000,by:'owner'}]}},advanceAudit:[],advanceRequests:{REQ:{id:'REQ',amount:6000}},advances:{'ADV-00033':{id:'ADV-00033',requestId:'REQ',employeeName:'Umair',amount:6000,date:'2026-09-13',account:'ICICI Bank 0992',payingNature:'PERSONAL',recoveries:[{ym:'2026-09',amount:6000,by:'owner'}]}}};
  const result=applyUmairSep13GroupedAdvanceCorrection(expenses,salary),advance=salary.advances['ADV-00033'],resolutions=expenses.bankReconciliationDrafts[draftId].resolutions;
  assert.equal(result.complete,true);assert.equal(advance.amount,10000);assert.equal(advance.recoveries.reduce((sum,row)=>sum+row.amount,0),10000);assert.equal(salary.advanceRequests.REQ.amount,10000);assert.deepEqual(Object.keys(resolutions),['bank-0','bank-1','bank-2']);Object.values(resolutions).forEach(resolution=>{assert.equal(resolution.action,'link_multiple_bank_entries');assert.equal(resolution.appId,'ADV-00033');assert.deepEqual(resolution.bankRowIds,['bank-0','bank-1','bank-2']);});assert.equal(expenses.bankReconciliationApprovals.APPROVAL.status,'superseded');
  assert.deepEqual(applyUmairSep13GroupedAdvanceCorrection(expenses,salary),{expensesChanged:false,salaryChanged:false,complete:true});
});

test('bank reversal candidates accept explicit evidence or one exact 12-digit reference pair',()=>{
  const debit={date:'2098-06-01',reference:'123456789012',description:'UPI outgoing',debit:665,credit:0},credit={date:'2098-06-01',reference:'123456789012',description:'REVERSED : UPI outgoing',debit:0,credit:665,reversal:true};
  const pairs=bankReversalPairCandidates([debit,credit,{...debit,reference:'123456789099'}]);assert.equal(pairs.length,1);assert.deepEqual(pairs[0].bankRowIds,['bank-0','bank-1']);assert.equal(pairs[0].amount,665);
  const referenceOnly=bankReversalPairCandidates([debit,{...credit,reversal:false,description:'Returned UPI'}]);assert.equal(referenceOnly.length,1);assert.equal(referenceOnly[0].referenceOnly,true);assert.equal(bankReversalPairCandidates([{...debit,reference:'WEAK'}, {...credit,reference:'WEAK',reversal:false,description:'Returned UPI'}]).length,0,'a weak shared label is not bank-reference evidence');
  assert.equal(bankReversalPairCandidates([debit,{...credit,credit:664}]).length,0);assert.equal(bankReversalPairCandidates([debit,{...credit,reference:'OTHER'}]).length,0);assert.equal(bankReversalPairCandidates([debit,credit,{...debit}]).length,0,'ambiguous reference occurrences require review');
});

test('compact UPI RVS narration pairs a failed debit with its returned credit',()=>{
  const rows=[
    {date:'2026-09-06',description:'UPI/LUVKUSH/7982361268@axl/UPI/Kotak Mahi',reference:'7982361268',debit:300,credit:0},
    {date:'2026-09-06',description:'UPI/RVSLLUVKUS/7982361268@axl/UPI/Kotak Mahi',reference:'7982361268',debit:0,credit:300}
  ];
  const pairs=bankReversalPairCandidates(rows);
  assert.equal(pairs.length,1);
  assert.deepEqual(pairs[0].bankRowIds,['bank-0','bank-1']);
  assert.equal(pairs[0].amount,300);
});

test('missing-bank expense refund is retained as a timing difference instead of being excluded',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(file)?fs.readFileSync(file):null,stored=baseline?JSON.parse(baseline):{},account='Axis Bank 3448',draftId='BRD-REFUND-TIMING',receiptId='REC-REFUND-TIMING',refundId='RF-REFUND-TIMING',date='2098-06-05';
  stored.expenses=stored.expenses||{};
  stored.expenses['EX-REFUND-TIMING']={id:'EX-REFUND-TIMING',nature:'SANKI',date,amount:134,paidAmount:134,status:'paid',approvedAt:date+'T08:00:00Z',vendor:'Porter',payments:[{id:'PAY-001',date,amount:134,account}]};
  stored.receipts=[{id:receiptId,expenseRefundId:refundId,nature:'SANKI',date,account,amount:134,source:'Porter',receiptType:'expense_refund'}];
  stored.expenseRefunds=[{id:refundId,nature:'SANKI',date,status:'received',amount:134,vendor:'Porter',sources:[{expenseId:'EX-REFUND-TIMING',paymentAllocations:[{paymentId:'PAY-001',amount:134,account}]}],components:[{id:'PART-001',mode:'bank',amount:134,receiver:'company',account,receiptId}]}];
  stored.bankStatements={};stored.openingBalances=Object.assign({},stored.openingBalances,{[account]:0});stored.bankReconciliationDrafts={[draftId]:{id:draftId,nature:'SANKI',account,transactions:[],summary:{from:date,to:date,openingBalance:0,closingBalance:0,totalDebits:0,totalCredits:0,validated:true},resolutions:{},createdBy:'gaganlambasanki',createdAt:new Date().toISOString(),expiresAt:'2099-01-01T00:00:00.000Z'}};
  fs.writeFileSync(file,JSON.stringify(stored));
  const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId,account}}),row=view.body.rows.find(value=>value.app&&value.app.id===receiptId);
  assert.equal(view.status,200);assert.equal(row.status,'missing_in_bank');assert.equal(row.app.kind,'expense_refund');
  const resolved=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId,rowId:row.id,action:'exclude',reason:'Already logged refund; bank entry belongs to another statement'}});
  assert.equal(resolved.status,200,JSON.stringify(resolved.body));
  const saved=JSON.parse(fs.readFileSync(file));assert.equal(saved.receipts.find(value=>value.id===receiptId).accountingExcluded,undefined);assert.equal(saved.bankReconciliationDrafts[draftId].resolutions[row.id].action,'timing_difference');assert.equal(saved.bankReconciliationDrafts[draftId].resolutions[row.id].protectedSourceRetained,true);
  if(baseline)fs.writeFileSync(file,baseline);else fs.rmSync(file,{force:true});
});

test('missing-bank refund review offers a dedicated audited exclusion action',()=>{
  const html=fs.readFileSync(path.join(__dirname,'../public/expenses.html'),'utf8');
  assert.match(html,/Exclude incorrect refund/);
  assert.match(html,/excludeIncorrectRefund/);
  assert.match(html,/expense-refunds\/.*\/void/);
});

test('ICICI 0992 Sep 6 repair pairs the failed 300 debit and reversal while preserving the successful retry',()=>{
  const draftId='BRD-ICICI0992-SEP06',store={oneTimeMigrations:{},auditLog:[],auditSeq:0,receipts:[{id:'REC-00081',date:'2026-09-06',amount:300,account:'ICICI Bank 0992',from:'RVSLLUVKUS'}],bankDateOverrides:{'REC-00081':{bankDate:'2026-09-06',reconciliationDraft:draftId}},bankReconciliationLinks:{'REC-00081':{reconciliationDraft:draftId}},bankReconciliationApprovals:{APP:{id:'APP',draftId,status:'pending'}},bankReconciliationDrafts:{[draftId]:{id:draftId,nature:'PERSONAL',account:'ICICI Bank 0992',transactions:[{date:'2026-09-06',description:'UPI/RVSLLUVKUS/7982361268@axl/UPI/Kotak Mahi',reference:'7982361268',debit:0,credit:300},{date:'2026-09-06',description:'UPI/LUVKUSH/7982361268-2@i/UPI/INDUSIND B',reference:'7982361268',debit:300,credit:0},{date:'2026-09-06',description:'UPI/LUVKUSH/7982361268@axl/UPI/Kotak Mahi',reference:'7982361268',debit:300,credit:0}],resolutions:{'bank-0':{action:'link_existing',appId:'REC-00081'},'bank-1':{action:'create_expense',appId:'EX-01028/PAY-001',vendor:'Common Vendor',category:'Miscellaneous Expenses'}}}}};
  assert.deepEqual(bankReversalPairCandidates(store.bankReconciliationDrafts[draftId].transactions).map(pair=>pair.bankRowIds),[['bank-2','bank-0']]);
  assert.equal(applyIcici0992Sep06ReversalRepair(store),true);const draft=store.bankReconciliationDrafts[draftId];
  assert.equal(draft.resolutions['bank-0'].action,'bank_reversal_pair');assert.equal(draft.resolutions['bank-2'].action,'bank_reversal_pair');assert.deepEqual(draft.resolutions['bank-0'].bankRowIds,['bank-2','bank-0']);assert.equal(draft.resolutions['bank-1'].appId,'EX-01028/PAY-001');assert.equal(store.receipts[0].accountingExcluded,true);assert.equal(store.bankDateOverrides['REC-00081'],undefined);assert.equal(store.bankReconciliationLinks['REC-00081'],undefined);assert.equal(store.bankReconciliationApprovals.APP.status,'superseded');assert.equal(applyIcici0992Sep06ReversalRepair(store),false);
});

test('ICICI 0992 historical rental bulk undo reopens only the 180 active credits for Sewak Park Hotel classification',()=>{
  const createdAt='2026-10-13T17:19:07.524Z',draftId='BRD-HOTEL-UNDO',ids=Array.from({length:181},(_,index)=>'REC-'+String(index+10).padStart(5,'0')).filter(id=>id!=='REC-00081'),receipts=ids.map((id,index)=>({id,nature:'PERSONAL',account:'ICICI Bank 0992',amount:index===ids.length-1?4620:1000,receiptType:'rental_income',category:'Rental Income',historicalBulk:true,createdBy:'gaganlambasanki',createdAt,bankReconciliationEvidence:{draftId,rowId:'bank-'+index}}));
  receipts.push({id:'REC-00081',nature:'PERSONAL',account:'ICICI Bank 0992',amount:300,receiptType:'rental_income',category:'Rental Income',historicalBulk:true,createdBy:'gaganlambasanki',createdAt,accountingExcluded:true});
  const store={receipts,oneTimeMigrations:{},auditLog:[],auditSeq:0,bankDateOverrides:{[ids[0]]:{reconciliationDraft:draftId}},bankReconciliationLinks:{[ids[0]]:{reconciliationDraft:draftId}},bankReconciliationApprovals:{APP:{id:'APP',draftId,status:'pending'}},bankReconciliationDrafts:{[draftId]:{id:draftId,nature:'PERSONAL',account:'ICICI Bank 0992',resolutions:{'bank-0':{action:'create_receipt',appId:ids[0],receiptId:ids[0]},'bank-debit':{action:'create_expense',appId:'EX-KEEP/PAY-001'}},transactionOwnership:{'bank-0':{nature:'PERSONAL',source:'historical_personal_workflow'},'bank-debit':{nature:'PERSONAL',source:'historical_personal_workflow'}}}}};
  assert.equal(applyIcici0992HotelIncomeBulkUndo(store),true);assert.equal(receipts.filter(receipt=>receipt.accountingExcluded).length,181);assert.equal(store.bankReconciliationDrafts[draftId].resolutions['bank-0'],undefined);assert.equal(store.bankReconciliationDrafts[draftId].resolutions['bank-debit'].appId,'EX-KEEP/PAY-001');assert.equal(store.bankReconciliationDrafts[draftId].transactionOwnership['bank-debit'].source,'historical_personal_workflow');assert.equal(store.bankReconciliationApprovals.APP.status,'superseded');assert.equal(store.oneTimeMigrations['undo-icici-0992-historical-rental-bulk-for-sewak-park-hotel-v1'].total,183620);assert.equal(applyIcici0992HotelIncomeBulkUndo(store),false);
});

test('ambiguous or unpaired marked bank reversals fail closed without fabricated transfers',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(file)?fs.readFileSync(file):null,account='IndusInd Bank 8181',date='2098-06-04',debit={date,description:'Failed UPI',reference:'123456789012',debit:665,credit:0,balance:335},credit={date,description:'REVERSED : Failed UPI',reference:'123456789012',debit:0,credit:665,balance:1000,reversal:true};
  [[credit],[debit,{...debit,balance:-330},credit]].forEach((transactions,index)=>{
    const stored=baseline?JSON.parse(baseline):{},id='BRD-AMBIGUOUS-REVERSAL-'+index,creditRowId='bank-'+(transactions.length-1);stored.oneTimeMigrations=Object.assign({},stored.oneTimeMigrations,{'register-indusind-8181-sanki-opening-2026-09-05':{appliedAt:'2098-01-01'}});stored.transfers=[];stored.receipts=[];stored.adjustments=[];stored.bankStatements={};stored.openingBalances=Object.assign({},stored.openingBalances,{[account]:1000});stored.bankReconciliationDrafts={[id]:{id,account,nature:'SANKI',transactions,summary:{from:date,to:date,openingBalance:1000,closingBalance:1000,validated:true},resolutions:{[creditRowId]:{action:'create_internal_transfer',otherAccount:'Axis Bank 3448',reason:'Legacy wrong classification'}},createdBy:'prashant',createdAt:new Date().toISOString(),expiresAt:'2099-01-01T00:00:00.000Z'}};fs.writeFileSync(file,JSON.stringify(stored));
    const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}}).body;assert.ok(view.reconciliationConflicts.some(x=>x.type==='unpaired_bank_reversal'));assert.equal(view.rows.find(x=>x.id===creditRowId).reversalReviewRequired,true);assert.equal(view.rows.find(x=>x.id===creditRowId).reversalPairCandidate,undefined);assert.equal(view.canFinalizeTransactions,false);
    assert.equal(invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'owner',body:{draftId:id,rowId:creditRowId,fromAccount:'Axis Bank 3448',sourceKind:'internal',note:'Cannot reinterpret reversal'}}).status,409);
    assert.equal(invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:creditRowId,action:'create_adjustment',reason:'Cannot hide reversal'}}).status,409);
    assert.equal(invoke('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:id,deferClosingBalance:true}}).status,409);
    if(index)assert.equal(invoke('POST','/api/expenses/bank-statements/create-expense',{role:'owner',body:{draftId:id,rowId:'bank-0',ledger:'Flowers',vendor:'Pradeep',particulars:'Ambiguous failed payment',billPhoto:'/proof.jpg',remark:'Cannot post'}}).status,409);
    assert.equal(JSON.parse(fs.readFileSync(file)).transfers.length,0);
  });
  if(baseline)fs.writeFileSync(file,baseline);else fs.rmSync(file,{force:true});
});

test('single bank links reject reuse and preserve every legacy conflicting bank row',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(file)?fs.readFileSync(file):null,stored=baseline?JSON.parse(baseline):{},account='IndusInd Bank 8181',id='BRD-REUSE-GUARD',appId='EX-REUSE-GUARD/PAY-001',date='2098-06-02';
  stored.oneTimeMigrations=Object.assign({},stored.oneTimeMigrations,{'register-indusind-8181-sanki-opening-2026-09-05':{appliedAt:'2098-01-01'}});
  stored.expenses=stored.expenses||{};stored.expenses['EX-REUSE-GUARD']={id:'EX-REUSE-GUARD',date,nature:'SANKI',status:'paid',approvedAt:date+'T10:00:00Z',vendor:'Pradeep',amount:665,paidAmount:665,payments:[{id:'PAY-001',date,amount:665,account}]};stored.openingBalances=Object.assign({},stored.openingBalances,{[account]:2000});stored.bankStatements={};stored.bankDateOverrides={};stored.bankReconciliationDrafts={[id]:{id,account,nature:'SANKI',transactions:[{date,description:'Pradeep actual payment',reference:'SUCCESS',debit:665,credit:0,balance:1335},{date,description:'Other payment',reference:'OTHER',debit:665,credit:0,balance:670}],summary:{from:date,to:date,openingBalance:2000,closingBalance:670,totalDebits:1330,totalCredits:0,validated:true},resolutions:{'bank-0':{action:'link_existing',appId,reason:'Successful reimbursement verified'}},matchingPolicy:'balanced_date_amount_v5',createdBy:'prashant',createdAt:new Date().toISOString(),expiresAt:'2099-01-01T00:00:00.000Z'}};fs.writeFileSync(file,JSON.stringify(stored));
  const rejected=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:'bank-1',action:'link_existing',appId,reason:'Attempt duplicate link'}});assert.equal(rejected.status,409,JSON.stringify(rejected.body));assert.equal(JSON.parse(fs.readFileSync(file)).bankReconciliationDrafts[id].resolutions['bank-0'].action,'link_existing');assert.equal(JSON.parse(fs.readFileSync(file)).bankReconciliationDrafts[id].resolutions['bank-1'],undefined);
  stored.bankReconciliationDrafts[id].resolutions['bank-1']={action:'link_existing',appId,reason:'Legacy duplicate'};fs.writeFileSync(file,JSON.stringify(stored));const conflicted=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}});assert.equal(conflicted.status,200);assert.equal(conflicted.body.rows.filter(x=>x.bank).length,2,'no bank row may be removed as a duplicate ledger counterpart');assert.ok(conflicted.body.reconciliationConflicts.some(x=>x.type==='duplicate_ledger_link'));assert.equal(conflicted.body.canFinalizeTransactions,false);assert.equal(conflicted.body.linkCandidates.some(x=>x.id===appId),false);
  assert.equal(invoke('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:id,deferClosingBalance:true}}).status,409,'conflicts cannot be bypassed by deferring the balance');
  assert.equal(invoke('POST','/api/expenses/bank-statements/resolve-balance',{role:'owner',body:{draftId:id,amount:1335,reason:'Cannot hide duplicate payment'}}).status,409,'an opening adjustment cannot hide conflicting bank decisions');
  if(baseline)fs.writeFileSync(file,baseline);else fs.rmSync(file,{force:true});
});

test('exact bank reference and amount safely offer one reviewed reversal pair without narration markers',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(file)?fs.readFileSync(file):null,stored=baseline?JSON.parse(baseline):{},account='Axis Bank 3448',id='BRD-REFERENCE-REVERSAL',date='2098-06-06',reference='635022625417';
  Object.assign(stored,{expenses:{},transfers:[],receipts:[],adjustments:[],reconciliationExpenses:[],vendorAdvances:[],loanRepayments:[],bankTruthMovements:[],bankStatements:{},bankDateOverrides:{},bankReconciliationLinks:{},bankReconciliationApprovals:{},openingBalances:{[account]:500}});
  stored.bankReconciliationDrafts={[id]:{id,account,nature:'SANKI',transactions:[{date,description:'UPI/ZOMATO LTD/Pay via bank',reference,debit:50,credit:0,balance:450},{date,description:'UPI/RENDZOMATO/return from merchant',reference,debit:0,credit:50,balance:500}],summary:{from:date,to:date,openingBalance:500,closingBalance:500,totalDebits:50,totalCredits:50,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',createdBy:'prashant',createdAt:new Date().toISOString(),expiresAt:'2099-01-01T00:00:00.000Z'}};
  fs.writeFileSync(file,JSON.stringify(stored));
  const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}});assert.equal(view.status,200,JSON.stringify(view.body));
  const pairRows=view.body.rows.filter(row=>row.bank&&row.reversalPairCandidate);assert.equal(pairRows.length,2);assert.equal(pairRows[0].reversalPairCandidate.reference,reference);assert.equal(pairRows[0].reversalPairCandidate.amount,50);assert.equal(pairRows[0].reversalPairCandidate.referenceOnly,true);assert.ok(pairRows.every(row=>row.reversalReviewRequired));
  const before=JSON.parse(fs.readFileSync(file)),counts=key=>Array.isArray(before[key])?before[key].length:Object.keys(before[key]||{}).length;
  const blocked=invoke('POST','/api/expenses/bank-statements/create-expense',{role:'owner',body:{draftId:id,rowId:'bank-0',ledger:'Food & Drinks Expense',vendor:'Zomato',particulars:'Must review exact reversal pair',billPhoto:'/proof.jpg',remark:'Attempted separate expense'}});assert.equal(blocked.status,409);
  const paired=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:'bank-0',action:'bank_reversal_pair',bankRowIds:['bank-0','bank-1'],reason:'Exact reference and amount confirm returned failed payment'}});assert.equal(paired.status,200,JSON.stringify(paired.body));assert.equal(paired.body.rows.filter(row=>row.resolution&&row.resolution.action==='bank_reversal_pair').length,2);assert.equal(paired.body.balanceDifference,0);
  const after=JSON.parse(fs.readFileSync(file));for(const key of ['expenses','receipts','transfers','adjustments'])assert.equal(Array.isArray(after[key])?after[key].length:Object.keys(after[key]||{}).length,counts(key),key+' must not gain a posting');assert.ok(after.auditLog.some(row=>row.action==='BANK_REVERSAL_PAIR_CONFIRMED'));
  if(baseline)fs.writeFileSync(file,baseline);else fs.rmSync(file,{force:true});
});

test('confirming an exact reversal safely voids its legacy draft-created expense without deleting evidence',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(file)?fs.readFileSync(file):null,stored=baseline?JSON.parse(baseline):{},account='Axis Bank 3448',id='BRD-LEGACY-POSTED-REVERSAL',expenseId='EX-LEGACY-REVERSAL',paymentId='PAY-001',date='2098-06-07',reference='635022625417',appId=expenseId+'/'+paymentId;
  Object.assign(stored,{expenses:{},transfers:[],receipts:[],adjustments:[],reconciliationExpenses:[],vendorAdvances:[],loanRepayments:[],bankTruthMovements:[],bankStatements:{},bankDateOverrides:{[appId]:{bankDate:date,reconciliationDraft:id,provisional:true}},bankReconciliationLinks:{},bankReconciliationApprovals:{},openingBalances:{[account]:500},auditLog:[],auditSeq:0});
  stored.expenses[expenseId]={id:expenseId,date,nature:'SANKI',particulars:'Zomato failed payment',vendor:'Zomato',ledger:'Food & Drinks Expense',amount:50,requestedAmount:50,paidAmount:50,status:'paid',approvedAt:date+'T12:00:00.000Z',approvedBy:'prashant',account,billPhoto:'/proof/zomato.jpg',payments:[{id:paymentId,date,amount:50,account,bankReconciliationDraft:id,bankReconciliationRow:'bank-0',paidAt:date+'T12:00:00.000Z',paidBy:'prashant'}],reconciliationSource:{draftId:id,rowId:'bank-0',bankReference:reference,bankDescription:'UPI/ZOMATO LTD',remark:'Originally treated as an expense'}};
  stored.bankReconciliationDrafts={[id]:{id,account,nature:'SANKI',transactions:[{date,description:'UPI/ZOMATO LTD/Pay via bank',reference,debit:50,credit:0,balance:450},{date,description:'UPI/RENDZOMATO/return from merchant',reference,debit:0,credit:50,balance:500}],summary:{from:date,to:date,openingBalance:500,closingBalance:500,totalDebits:50,totalCredits:50,validated:true},resolutions:{'bank-0':{action:'create_expense',appId,expenseId,category:'Food & Drinks Expense',reason:'Originally treated as an expense'}},matchingPolicy:'balanced_date_amount_v5',createdBy:'prashant',createdAt:new Date().toISOString(),expiresAt:'2099-01-01T00:00:00.000Z'}};
  fs.writeFileSync(file,JSON.stringify(stored));
  const paired=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:'bank-0',action:'bank_reversal_pair',bankRowIds:['bank-0','bank-1'],particulars:'Refund',reason:'Exact reference confirms failed Zomato payment returned by the bank'}});assert.equal(paired.status,200,JSON.stringify(paired.body));assert.equal(paired.body.rows.filter(row=>row.resolution&&row.resolution.action==='bank_reversal_pair').length,2);assert.equal(paired.body.balanceDifference,0);
  const after=JSON.parse(fs.readFileSync(file)),expense=after.expenses[expenseId],decision=after.bankReconciliationDrafts[id].decisionAudit.at(-1);assert.ok(expense,'the source record is retained');assert.equal(expense.accountingExcluded,true);assert.equal(expense.status,'voided');assert.equal(expense.paidAmount,0);assert.equal(expense.payments[0].accountingExcluded,true);assert.equal(expense.billPhoto,'/proof/zomato.jpg');assert.equal(after.bankDateOverrides[appId],undefined);assert.equal(decision.correctedExpenses[0].expenseId,expenseId);assert.ok(after.auditLog.some(row=>row.action==='BANK_REVERSAL_SOURCE_EXPENSE_VOIDED'&&row.subjectId===expenseId));assert.ok(after.auditLog.some(row=>row.action==='BANK_REVERSAL_PAIR_CONFIRMED'));
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account,from:date,to:date}});assert.equal(ledger.status,200,JSON.stringify(ledger.body));assert.equal(ledger.body.entries.some(entry=>entry.id===appId),false,'the voided payment no longer moves the account ledger');
  const spending=invoke('GET','/api/expenses/spending-dashboard',{role:'owner',query:{nature:'SANKI',from:date,to:date}});assert.equal(spending.status,200);assert.equal(spending.body.payments.some(payment=>payment.id===expenseId),false,'the voided failed payment is not an expense');
  if(baseline)fs.writeFileSync(file,baseline);else fs.rmSync(file,{force:true});
});

test('automatic reversal correction fails closed when the draft-created expense has dependent activity',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(file)?fs.readFileSync(file):null,stored=baseline?JSON.parse(baseline):{},account='Axis Bank 3448',id='BRD-DEPENDENT-POSTED-REVERSAL',expenseId='EX-DEPENDENT-REVERSAL',date='2098-06-07',reference='635022625417';
  Object.assign(stored,{expenses:{},transfers:[],receipts:[],adjustments:[],reconciliationExpenses:[],vendorAdvances:[],bankStatements:{},bankDateOverrides:{},bankReconciliationLinks:{},bankReconciliationApprovals:{},openingBalances:{[account]:500},auditLog:[],auditSeq:0});
  stored.expenses[expenseId]={id:expenseId,date,nature:'SANKI',amount:50,paidAmount:50,status:'paid',approvedAt:date,account,payments:[{id:'PAY-001',date,amount:50,account,bankReconciliationDraft:id,bankReconciliationRow:'bank-0'}],reimbursementPayments:[{id:'REIM-001',date,amount:50,account:'Arshpreet 1919'}],reconciliationSource:{draftId:id,rowId:'bank-0',bankReference:reference}};
  stored.bankReconciliationDrafts={[id]:{id,account,nature:'SANKI',transactions:[{date,description:'Failed payment',reference,debit:50,credit:0,balance:450},{date,description:'Returned payment',reference,debit:0,credit:50,balance:500}],summary:{from:date,to:date,openingBalance:500,closingBalance:500,totalDebits:50,totalCredits:50,validated:true},resolutions:{'bank-0':{action:'create_expense',appId:expenseId+'/PAY-001',expenseId}},createdBy:'prashant',createdAt:new Date().toISOString()}};
  fs.writeFileSync(file,JSON.stringify(stored));assert.equal(invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}}).status,200);const before=JSON.parse(fs.readFileSync(file));const blocked=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:'bank-0',action:'bank_reversal_pair',bankRowIds:['bank-0','bank-1'],reason:'Reference confirms reversal'}});assert.equal(blocked.status,409,JSON.stringify(blocked.body));const after=JSON.parse(fs.readFileSync(file));assert.deepEqual(after.expenses[expenseId],before.expenses[expenseId],'a dependent expense must not be changed automatically');assert.deepEqual(after.bankReconciliationDrafts[id].resolutions,before.bankReconciliationDrafts[id].resolutions);
  if(baseline)fs.writeFileSync(file,baseline);else fs.rmSync(file,{force:true});
});

test('automatic reference pairing fails closed for weak, delayed, mismatched or ambiguous evidence',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(file)?fs.readFileSync(file):null,base=baseline?JSON.parse(baseline):{},account='Axis Bank 3448',date='2098-06-06',ref='635022625417';
  const cases=[
    {name:'weak reference',rows:[{date,reference:'ZOMATO',debit:50,credit:0,balance:450},{date,reference:'ZOMATO',debit:0,credit:50,balance:500}]},
    {name:'delayed credit',rows:[{date,reference:ref,debit:50,credit:0,balance:450},{date:'2098-06-08',reference:ref,debit:0,credit:50,balance:500}]},
    {name:'amount mismatch',rows:[{date,reference:ref,debit:50,credit:0,balance:450},{date,reference:ref,debit:0,credit:49,balance:499}]},
    {name:'ambiguous debit',rows:[{date,reference:ref,debit:50,credit:0,balance:450},{date,reference:ref,debit:50,credit:0,balance:400},{date,reference:ref,debit:0,credit:50,balance:450}]}
  ];
  cases.forEach((entry,index)=>{
    const stored=JSON.parse(JSON.stringify(base)),id='BRD-REFERENCE-REJECT-'+index,opening=500,closing=entry.rows.at(-1).balance;
    entry.rows.forEach(row=>{row.description='Unmarked bank transaction';});
    Object.assign(stored,{expenses:{},transfers:[],receipts:[],adjustments:[],reconciliationExpenses:[],vendorAdvances:[],loanRepayments:[],bankTruthMovements:[],bankStatements:{},bankDateOverrides:{},bankReconciliationLinks:{},bankReconciliationApprovals:{},openingBalances:{[account]:opening}});
    stored.bankReconciliationDrafts={[id]:{id,account,nature:'SANKI',transactions:entry.rows,summary:{from:entry.rows[0].date,to:entry.rows.at(-1).date,openingBalance:opening,closingBalance:closing,totalDebits:entry.rows.reduce((sum,row)=>sum+row.debit,0),totalCredits:entry.rows.reduce((sum,row)=>sum+row.credit,0),validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',createdBy:'prashant',createdAt:new Date().toISOString(),expiresAt:'2099-01-01T00:00:00.000Z'}};
    fs.writeFileSync(file,JSON.stringify(stored));const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}});assert.equal(view.status,200,entry.name+': '+JSON.stringify(view.body));assert.equal(view.body.rows.some(row=>row.reversalPairCandidate),false,entry.name);
  });
  if(baseline)fs.writeFileSync(file,baseline);else fs.rmSync(file,{force:true});
});

test('failed payment pairing repairs only reviewed unposted decisions and retains successful reimbursement',async()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(file)?fs.readFileSync(file):null,stored=baseline?JSON.parse(baseline):{},account='IndusInd Bank 8181',id='BRD-FAILED-REVERSED',appId='EX-REVERSAL/PAY-001',date='2098-06-03';
  stored.oneTimeMigrations=Object.assign({},stored.oneTimeMigrations,{'register-indusind-8181-sanki-opening-2026-09-05':{appliedAt:'2098-01-01'}});
  stored.expenses=stored.expenses||{};stored.expenses['EX-REVERSAL']={id:'EX-REVERSAL',date,nature:'SANKI',status:'paid',approvedAt:date+'T10:00:00Z',vendor:'Pradeep',amount:665,paidAmount:665,payments:[{id:'PAY-001',date,amount:665,account}]};stored.transfers=[];stored.receipts=[];stored.adjustments=[];stored.bankStatements={};stored.openingBalances=Object.assign({},stored.openingBalances,{[account]:1000});stored.bankDateOverrides={[appId]:{bankDate:date,reconciliationDraft:id,provisional:true}};stored.bankReconciliationDrafts={[id]:{id,account,nature:'SANKI',transactions:[{date,description:'Pradeep successful reimbursement',reference:'123456789099',debit:665,credit:0,balance:335},{date,description:'Pradeep failed UPI',reference:'123456789012',debit:665,credit:0,balance:-330},{date,description:'REVERSED : Pradeep failed UPI',reference:'123456789012',debit:0,credit:665,balance:335,reversal:true}],summary:{from:date,to:date,openingBalance:1000,closingBalance:335,totalDebits:1330,totalCredits:665,validated:true},resolutions:{'bank-0':{action:'linked_existing_counterpart',appId,linkedRowId:'bank-1',reason:'Legacy overwritten success'},'bank-1':{action:'link_existing',appId,linkedRowId:'bank-0',reason:'Legacy duplicate'},'bank-2':{action:'create_internal_transfer',otherAccount:'Axis Bank 3448',reason:'Incorrect funding classification'}},matchingPolicy:'balanced_date_amount_v5',createdBy:'prashant',createdAt:new Date().toISOString(),expiresAt:'2099-01-01T00:00:00.000Z'}};fs.writeFileSync(file,JSON.stringify(stored));
  const before=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}}).body;assert.equal(before.rows.filter(x=>x.bank).length,3);assert.ok(before.reconciliationConflicts.length);assert.equal(before.rows.find(x=>x.id==='bank-2').reversalPairCandidate.reference,'123456789012');const countedBefore=JSON.parse(fs.readFileSync(file)),receiptCount=(countedBefore.receipts||[]).length;
  assert.equal(invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:'bank-1',action:'bank_reversal_pair',bankRowIds:['bank-1','bank-2']}}).status,400,'pair confirmation needs a reason');
  const paired=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:'bank-1',action:'bank_reversal_pair',bankRowIds:['bank-1','bank-2'],reason:'Statement confirms failed UPI and exact reversal'}});assert.equal(paired.status,200,JSON.stringify(paired.body));assert.equal(paired.body.reconciliationConflicts.length,0);assert.equal(paired.body.rows.filter(x=>x.resolution&&x.resolution.action==='bank_reversal_pair').length,2);assert.equal(paired.body.ledgerClosing,335);assert.equal(paired.body.balanceDifference,0);const success=paired.body.rows.find(x=>x.id==='bank-0');assert.equal(success.app.id,appId);assert.equal(success.status,'matched');
  let after=JSON.parse(fs.readFileSync(file));assert.equal(after.transfers.length,0);assert.equal(after.receipts.length,receiptCount);assert.equal(after.adjustments.length,0);assert.equal(after.bankReconciliationDrafts[id].decisionAudit.at(-1).previous['bank-0'].action,'linked_existing_counterpart');assert.ok(after.auditLog.some(x=>x.action==='BANK_REVERSAL_PAIR_CONFIRMED'));
  assert.equal(invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:'bank-0',action:'accept_match',particulars:'Verified successful debit against the displayed ledger entry'}}).status,200);
  assert.equal(invoke('POST','/api/expenses/bank-statements/undo',{role:'owner',body:{draftId:id,rowId:'bank-2'}}).status,400,'group Undo requires a recorded reason');
  const undone=invoke('POST','/api/expenses/bank-statements/undo',{role:'owner',body:{draftId:id,rowId:'bank-2',reason:'Review original bank reversal evidence again'}});assert.equal(undone.status,200,JSON.stringify(undone.body));assert.equal(undone.body.rows.filter(x=>x.resolution&&x.resolution.action==='bank_reversal_pair').length,0);after=JSON.parse(fs.readFileSync(file));assert.equal(after.bankReconciliationDrafts[id].resolutions['bank-0'].appId,appId);assert.ok(after.auditLog.some(x=>x.action==='BANK_REVERSAL_PAIR_UNDONE'));
  assert.equal(invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'owner',body:{draftId:id,rowId:'bank-2',sourceKind:'internal',fromAccount:'Axis Bank 3448',note:'Not genuine funding'}}).status,409);
  assert.equal(invoke('POST','/api/expenses/bank-statements/create-expense',{role:'owner',body:{draftId:id,rowId:'bank-1',ledger:'Flowers',vendor:'Pradeep',particulars:'Not a genuine expense',billPhoto:'/proof.jpg',remark:'Failed payment'}}).status,409);
  assert.equal(invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:'bank-1',action:'bank_reversal_pair',bankRowIds:['bank-1','bank-2'],reason:'Reviewed reversal retained'}}).status,200);
  const draft=JSON.parse(fs.readFileSync(file)).bankReconciliationDrafts[id],finalized=await invokeThroughRouterAsync('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:id}});assert.equal(finalized.status,200,JSON.stringify(finalized.body));applyFinalizedInternalTransfers(draft,'owner-user');after=JSON.parse(fs.readFileSync(file));assert.equal(Object.values(after.bankStatements[account].transactions).length,3);assert.equal(after.transfers.length,0);assert.equal(after.expenses['EX-REVERSAL'].payments.length,1);
  const pairHistory=after.bankStatements[account].imports.at(-1).reconciliationRows.filter(x=>x.resolutionAction==='bank_reversal_pair');assert.equal(pairHistory.length,2);assert.equal(pairHistory[0].decision,'Failed payment + bank reversal (net ₹0)');assert.equal(pairHistory[0].groupId,pairHistory[1].groupId);assert.deepEqual(pairHistory[0].bankRowIds,['bank-1','bank-2']);assert.equal(pairHistory[0].linkedRecordIds.length,0,'reversal evidence never marks the successful reimbursement twice');
  if(baseline)fs.writeFileSync(file,baseline);else fs.rmSync(file,{force:true});
});

test('all existing-ledger linking paths reject another active draft claim before changing records',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(file)?fs.readFileSync(file):null,stored=baseline?JSON.parse(baseline):{},account='IndusInd Bank 8181',id='BRD-CROSS-CLAIM',otherId='BRD-CROSS-CLAIM-OTHER',appId='EX-CROSS-CLAIM/PAY-001',date='2098-06-05';
  stored.oneTimeMigrations=Object.assign({},stored.oneTimeMigrations,{'register-indusind-8181-sanki-opening-2026-09-05':{appliedAt:'2098-01-01'}});stored.expenses=stored.expenses||{};stored.expenses['EX-CROSS-CLAIM']={id:'EX-CROSS-CLAIM',date,nature:'SANKI',status:'paid',approvedAt:date+'T10:00:00Z',vendor:'Demo Vendor',amount:665,paidAmount:665,payments:[{id:'PAY-001',date,amount:665,account}]};stored.bankStatements={};stored.bankDateOverrides={};const base={account,nature:'SANKI',transactions:[{date,description:'Demo Vendor',reference:'DEMO-ONLY',debit:665,credit:0,balance:335}],summary:{from:date,to:date,openingBalance:1000,closingBalance:335,validated:true},resolutions:{},createdBy:'prashant',createdAt:new Date().toISOString(),expiresAt:'2099-01-01T00:00:00.000Z'};stored.bankReconciliationDrafts={[id]:{...base,id},[otherId]:{...base,id:otherId,resolutions:{'bank-0':{action:'link_existing',appId,reason:'Claimed in another active statement'}}}};fs.writeFileSync(file,JSON.stringify(stored));
  const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}}).body,entry=view.rows.find(x=>x.id==='bank-0');assert.equal(entry.status,'missing_in_app','foreign claims cannot become new automatic bank matches');assert.equal(view.rows.some(x=>x.app&&x.app.id===appId),false,'the earlier protected period owns this ledger row');assert.equal(view.linkCandidates.some(x=>x.id===appId),false);
  ['accept_match','link_existing','link_multiple_existing','link_multiple_bank_entries','link_with_rounding','vendor_advance_split','split_allocation','opening_vendor_payable_split','exclude'].forEach(action=>{const rejected=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:'bank-0',action,appId,appIds:[appId],bankRowIds:['bank-0','bank-1'],reason:'Cannot reuse a claimed ledger entry',principalAmount:660,chargeAmount:5}});assert.equal(rejected.status,409,action+': '+JSON.stringify(rejected.body));});
  const after=JSON.parse(fs.readFileSync(file));assert.deepEqual(after.bankReconciliationDrafts[id].resolutions,{});assert.deepEqual(after.bankDateOverrides,{});assert.equal(after.bankReconciliationDrafts[otherId].resolutions['bank-0'].appId,appId);assert.match(fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8'),/x\.ledgerClaimedElsewhere/);
  if(baseline)fs.writeFileSync(file,baseline);else fs.rmSync(file,{force:true});
});

test('Owner can safely recheck a finalized pending 7883 balance without creating an adjustment',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(file)?fs.readFileSync(file,'utf8'):null;
  try{
    const s=baseline?JSON.parse(baseline):{},account='IndusInd Bank 7883',recordId='BST-7883-RECHECK';
    Object.assign(s,{expenses:{},receipts:[],transfers:[],vendorAdvances:[],bankTruthMovements:[],reconciliationExpenses:[],bankDateOverrides:{},bankMovementAuthority:{},bankReconciliationDrafts:{}});
    s.adjustments=[{id:'ADJ-7883-CREDIT',nature:'SANKI',account,amount:50,date:'2026-11-13',note:'Verified receipt'}];
    s.physicalBankOpeningBalances={[account]:100};s.openingBalanceDatesByNature={SAMAST:{[account]:'2026-08-22'},PERSONAL:{[account]:'2026-08-22'}};
    s.bankStatements={[account]:{transactions:{},imports:[{id:recordId,draftId:'BRD-7883-RECHECK',from:'2026-11-13',to:'2026-11-13',statementSummary:{openingBalance:100,closingBalance:150,totalDebits:0,totalCredits:50,validated:true},ledgerClosingBalance:100,balanceDifference:50,balanceReconciled:false,closingBalanceDeferred:true}],reconciledThrough:'2026-11-13',lastReconciliation:{draftId:'BRD-7883-RECHECK',through:'2026-11-13',closingBalance:150,ledgerClosingBalance:100,balanceDifference:50,balanceReconciled:false,closingBalanceDeferred:true}}};
    fs.writeFileSync(file,JSON.stringify(s));
    const denied=invoke('POST','/api/expenses/bank-statements/recheck-finalized-balance',{role:'admin',body:{nature:'SAMAST',account,recordId}});assert.equal(denied.status,403);
    const result=invoke('POST','/api/expenses/bank-statements/recheck-finalized-balance',{role:'owner',body:{nature:'SAMAST',account,recordId}});
    assert.equal(result.status,200,JSON.stringify(result.body));assert.equal(result.body.balanceDifference,0);assert.equal(result.body.balanceReconciled,true);
    const saved=JSON.parse(fs.readFileSync(file,'utf8')),record=saved.bankStatements[account].imports[0];
    assert.equal(record.ledgerClosingBalance,150);assert.equal(record.closingBalanceDeferred,false);assert.equal(saved.adjustments.length,1);
    assert.ok(saved.auditLog.some(entry=>entry.action==='FINALIZED_SHARED_BANK_BALANCE_RECHECKED'&&entry.subjectId===recordId));
  }finally{if(baseline)fs.writeFileSync(file,baseline);else fs.rmSync(file,{force:true});}
});

test('7883 recheck restores one exact missing finalized transfer from immutable audit evidence',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(file)?fs.readFileSync(file,'utf8'):null;
  try{
    const s=baseline?JSON.parse(baseline):{},account='IndusInd Bank 7883',recordId='BST-1794656332236',draftId='BRD-1794655146835-4d51d4',transferId='TR-00265',date='2026-11-13',createdAt='2026-11-14T11:38:00.000Z',recheckedAt='2026-11-15T12:00:00.000Z';
    const transfer={id:transferId,nature:'PERSONAL',fromNature:'PERSONAL',toNature:'PERSONAL',classification:'internal_transfer',fromAccount:account,toAccount:'Namita 5464',amount:70000,date,proof:'',bankStatementEvidence:true,bankReference:'319100955023',note:'Transfer for Home Expenses',bankRowId:'bank-0',reconciliationDraft:draftId,createdBy:'gaganlambasanki',createdAt};
    const row={id:'bank-0',bank:{date,description:'UPI/319100955023/DR /NAMI/HDFC/1988@ok hdfcbank',reference:'319100955023',debit:70000,credit:0,balance:49909.35},ledger:null,linkedRecordIds:[],decision:'Created bank-confirmed internal transfer',reason:'Transfer for Home Expenses'};
    Object.assign(s,{expenses:{},receipts:[],transfers:[],vendorAdvances:[],bankTruthMovements:[],reconciliationExpenses:[],bankDateOverrides:{},bankMovementAuthority:{},bankReconciliationDrafts:{},adjustments:[]});
    s.bankStatements={[account]:{transactions:{},imports:[{id:recordId,draftId,from:date,to:date,statementSummary:{openingBalance:119909.35,closingBalance:49909.35,totalDebits:70000,totalCredits:0,validated:true},reconciliationRows:[row],carryForwardNet:-7241,ledgerClosingBalance:134533.40,balanceDifference:-84624.05,balanceReconciled:false,closingBalanceDeferred:true}],reconciledThrough:date,lastReconciliation:{draftId,through:date,closingBalance:49909.35,ledgerClosingBalance:134533.40,balanceDifference:-84624.05,balanceReconciled:false,closingBalanceDeferred:true}}};
    s.auditLog=[
      {id:'AUD-006172',at:createdAt,action:'BANK_CONFIRMED_TRANSFER_CREATED',subjectType:'transfer',subjectId:transferId,after:transfer},
      {id:'AUD-006173',at:recheckedAt,action:'FINALIZED_SHARED_BANK_BALANCE_RECHECKED',subjectType:'bank_reconciliation',subjectId:recordId,before:{ledgerClosingBalance:42668.35,balanceDifference:7241,balanceReconciled:false,closingBalanceDeferred:true},after:{statementClosingBalance:49909.35,ledgerClosingBalance:134533.40,balanceDifference:-84624.05,balanceReconciled:false,closingBalanceDeferred:true}}
    ];
    fs.writeFileSync(file,JSON.stringify(s));
    const result=invoke('POST','/api/expenses/bank-statements/recheck-finalized-balance',{role:'owner',body:{nature:'SAMAST',account,recordId}});
    assert.equal(result.status,200,JSON.stringify(result.body));assert.deepEqual(result.body.recoveredTransfers,[transferId]);assert.equal(result.body.ledgerClosingBalance,42668.35);assert.equal(result.body.balanceDifference,7241);assert.equal(result.body.balanceReconciled,false);
    const saved=JSON.parse(fs.readFileSync(file,'utf8')),record=saved.bankStatements[account].imports[0],savedRow=record.reconciliationRows[0],restored=saved.transfers.find(item=>item.id===transferId);
    assert.ok(restored);assert.equal(restored.fromAccount,account);assert.equal(restored.toAccount,'Namita 5464');assert.equal(restored.amount,70000);assert.deepEqual(savedRow.linkedRecordIds,[transferId]);assert.equal(savedRow.ledger.id,transferId);assert.equal(savedRow.decision,'Restored bank-confirmed transfer');
    assert.equal(record.ledgerClosingBalance,42668.35);assert.equal(record.balanceDifference,7241);assert.equal(saved.bankStatements[account].lastReconciliation.ledgerClosingBalance,42668.35);assert.equal(saved.adjustments.length,0);
    assert.ok(saved.auditLog.some(entry=>entry.action==='FINALIZED_SHARED_BANK_TRANSFER_RESTORED_FROM_AUDIT'&&entry.subjectId===transferId));
  }finally{if(baseline)fs.writeFileSync(file,baseline);else fs.rmSync(file,{force:true});}
});

test('7883 recheck refuses an unlinked finalized bank row without unique immutable evidence',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(file)?fs.readFileSync(file,'utf8'):null;
  try{
    const s=baseline?JSON.parse(baseline):{},account='IndusInd Bank 7883',recordId='BST-7883-AMBIGUOUS',draftId='BRD-7883-AMBIGUOUS',date='2026-11-13';
    Object.assign(s,{expenses:{},receipts:[],transfers:[],vendorAdvances:[],bankTruthMovements:[],reconciliationExpenses:[],bankDateOverrides:{},bankMovementAuthority:{},bankReconciliationDrafts:{},adjustments:[],auditLog:[]});
    s.bankStatements={[account]:{transactions:{},imports:[{id:recordId,draftId,from:date,to:date,statementSummary:{openingBalance:1000,closingBalance:500,totalDebits:500,totalCredits:0,validated:true},reconciliationRows:[{id:'bank-0',bank:{date,description:'Unknown transfer',reference:'123456789012',debit:500,credit:0,balance:500},ledger:null,linkedRecordIds:[],decision:'Reviewed'}],ledgerClosingBalance:500,balanceDifference:0,balanceReconciled:false,closingBalanceDeferred:true}],lastReconciliation:{draftId,through:date,closingBalance:500,ledgerClosingBalance:500,balanceDifference:0,balanceReconciled:false,closingBalanceDeferred:true}}};
    fs.writeFileSync(file,JSON.stringify(s));
    const result=invoke('POST','/api/expenses/bank-statements/recheck-finalized-balance',{role:'owner',body:{nature:'SAMAST',account,recordId}});
    assert.equal(result.status,409);assert.match(result.body.error,/without a ledger connection/i);assert.equal(result.body.unresolvedRows.length,1);
    const saved=JSON.parse(fs.readFileSync(file,'utf8')),record=saved.bankStatements[account].imports[0];assert.equal(record.ledgerClosingBalance,500);assert.equal(record.balanceDifference,0);assert.equal(saved.transfers.length,0);assert.equal(saved.auditLog.some(entry=>entry.action==='FINALIZED_SHARED_BANK_BALANCE_RECHECKED'||entry.action==='FINALIZED_SHARED_BANK_TRANSFER_RESTORED_FROM_AUDIT'),false);
  }finally{if(baseline)fs.writeFileSync(file,baseline);else fs.rmSync(file,{force:true});}
});

test.after(() => {
  fs.rmSync(tempDir, { recursive: true, force: true });
});

test('EX-00122 keeps its ₹58 expense while correcting Counter Cash from ₹34 to ₹60',()=>{
  const store={expenses:{'EX-00122':{id:'EX-00122',nature:'SANKI',amount:58,paidAmount:34,status:'partially_paid',payments:[{id:'PAY-001',amount:34,account:'Counter Cash',paymentType:'Cash'}]}},oneTimeMigrations:{},auditLog:[],auditSeq:0};
  assert.equal(applyEx00122CashPaymentCorrection(store),true);
  const expense=store.expenses['EX-00122'],payment=expense.payments[0];
  assert.equal(expense.amount,58);assert.equal(payment.amount,60);assert.equal(payment.cashRoundingAmount,2);assert.equal(expense.paidAmount,60);assert.equal(expense.status,'paid');assert.equal(expense.cashSettlementDifference,2);
  assert.equal(store.auditLog.at(-1).action,'PAYMENT_AMOUNT_CORRECTED');assert.equal(store.auditLog.at(-1).before.payment.amount,34);assert.equal(store.auditLog.at(-1).after.payment.amount,60);
  assert.equal(applyEx00122CashPaymentCorrection(store),false,'the production correction is idempotent');
});

test('26 August perfume sale posts ₹1,000 to Counter Cash and ₹799 to Paytm clearing once',()=>{
  const store={receipts:[],receiptSeq:4,oneTimeMigrations:{},auditLog:[],auditSeq:0};
  assert.equal(applyMissingPerfumeSale(store),true);
  assert.equal(store.receipts.length,2);
  const cash=store.receipts.find(x=>x.account==='Counter Cash'),paytm=store.receipts.find(x=>x.account==='Paytm Settlement Clearing');
  assert.equal(cash.amount,1000);assert.equal(paytm.amount,799);assert.equal(cash.receiptType,'product_sale');assert.equal(paytm.receiptType,'product_sale');
  assert.equal(cash.manualSaleId,paytm.manualSaleId);assert.equal(cash.saleTotal,1799);assert.equal(paytm.saleTotal,1799);assert.equal(paytm.inventoryStatus,'unmapped_no_sku');
  assert.equal(store.auditLog.length,2);assert.equal(store.auditLog.every(x=>x.action==='PRODUCT_SALE_RECEIPT_RECORDED'),true);
  assert.equal(applyMissingPerfumeSale(store),false,'the split sale cannot be duplicated on another load');
  assert.equal(store.receipts.length,2);
});

test('EX-00120 uses the exact ₹651.90 bank amount and removes only ADJ-0003',()=>{
  const account='Prashant Axis 3645',store={
    expenses:{'EX-00120':{id:'EX-00120',nature:'SANKI',amount:652,requestedAmount:652,paidAmount:652,status:'paid',payments:[{id:'PAY-001',amount:652,date:'2026-08-28',account}]}},
    adjustments:[{id:'ADJ-0003',nature:'SANKI',account,amount:.10,date:'2026-08-27',bankReference:'660545756771'},{id:'ADJ-KEEP',nature:'SANKI',account,amount:25,date:'2026-08-27'}],
    reconciliationExpenses:[{id:'BRE-ADJ-0003',adjustmentId:'ADJ-0003'},{id:'BRE-KEEP',adjustmentId:'ADJ-KEEP'}],bankDateOverrides:{'ADJ-0003':{bankDate:'2026-08-27'},'EX-00120/PAY-001':{bankDate:'2026-08-27'},'ADJ-KEEP':{bankDate:'2026-08-27'}},
    bankReconciliationDrafts:{D1:{id:'D1',nature:'SANKI',account,transactions:[],summary:{},resolutions:{'bank-61':{action:'link_multiple_existing',appIds:['EX-00120/PAY-001','ADJ-0003'],reason:'Old rounding link'},'app-0':{action:'exclude',appId:'ADJ-0003',reason:'Old adjustment'},'app-1':{action:'exclude',appId:'ADJ-KEEP',reason:'Keep this resolution'},'bank-55':{action:'exclude',reason:'Unrelated bank decision'}}}},
    oneTimeMigrations:{},auditLog:[],auditSeq:0,transfers:[],receipts:[],vendorAdvances:[],vendorOpeningPayables:[],paytmSettlements:[]
  };
  assert.equal(applyEx00120ExactBankAmountCorrection(store),true);
  const expense=store.expenses['EX-00120'];assert.equal(expense.amount,651.90);assert.equal(expense.requestedAmount,651.90);assert.equal(expense.payments[0].amount,651.90);assert.equal(expense.paidAmount,651.90);assert.equal(expense.status,'paid');
  assert.equal(store.adjustments.some(x=>x.id==='ADJ-0003'),false);assert.equal(store.adjustments.some(x=>x.id==='ADJ-KEEP'),true);assert.equal(store.reconciliationExpenses.some(x=>x.adjustmentId==='ADJ-0003'),false);assert.equal(store.reconciliationExpenses.some(x=>x.adjustmentId==='ADJ-KEEP'),true);assert.equal(store.bankDateOverrides['ADJ-0003'],undefined);assert.ok(store.bankDateOverrides['EX-00120/PAY-001']);
  assert.equal(store.bankReconciliationDrafts.D1.resolutions['bank-61'],undefined);assert.equal(store.bankReconciliationDrafts.D1.resolutions['app-0'].appId,'ADJ-KEEP');assert.deepEqual(store.bankReconciliationDrafts.D1.resolutions['bank-55'],{action:'exclude',reason:'Unrelated bank decision'});
  assert.equal(store.auditLog.at(-1).action,'EXPENSE_BANK_AMOUNT_CORRECTED');assert.equal(store.auditLog.at(-1).before.expenseAmount,652);assert.equal(store.auditLog.at(-1).after.expenseAmount,651.90);
  assert.equal(applyEx00120ExactBankAmountCorrection(store),false,'the correction is idempotent');
});

test('strict reconciliation policy separates same-date same-amount parties and preserves manual decisions',()=>{
  const account='Prashant Axis 3645',store={expenses:{'EX-00032':{id:'EX-00032',nature:'SANKI',status:'paid',approvedAt:'2026-08-24T10:00:00Z',vendor:'Kalu Flowers & Fruits',amount:200,paidAmount:200,payments:[{id:'PAY-001',date:'2026-08-24',amount:200,account}]},'EX-MANUAL':{id:'EX-MANUAL',nature:'SANKI',status:'paid',approvedAt:'2026-08-24T10:00:00Z',vendor:'Manual vendor',amount:50,paidAmount:50,payments:[{id:'PAY-001',date:'2026-08-24',amount:50,account}]},'EX-00120':{id:'EX-00120',nature:'SANKI',status:'paid',approvedAt:'2026-08-27T10:00:00Z',vendor:'Vi',amount:651.90,paidAmount:651.90,payments:[{id:'PAY-001',date:'2026-08-27',amount:651.90,account}]}},adjustments:[],vendorAdvances:[],receipts:[],transfers:[],receivables:{},vendorOpeningPayables:[],paytmSettlements:[],oneTimeMigrations:{},auditLog:[],auditSeq:0,bankDateOverrides:{'EX-00120/PAY-001':{bankDate:'2026-08-27',bankReference:'660545756771'}},bankReconciliationDrafts:{D1:{id:'D1',account,nature:'SANKI',transactions:[{date:'2026-08-24',description:'UPI/P2M/623647818325/Ferns n petals',reference:'623647818325',debit:200,credit:0},{date:'2026-08-24',description:'Unrelated bank narration',reference:'KEEP',debit:50,credit:0},{date:'2026-08-27',description:'UPI/P2M/660545756771/Euronet Services India',reference:'660545756771',debit:651.90,credit:0}],summary:{from:'2026-08-24',to:'2026-08-27',closingBalance:-901.90},resolutions:{'bank-1':{action:'link_existing',appId:'EX-MANUAL/PAY-001',reason:'Keep manual decision'}}}}};
  assert.equal(applyStrictReconciliationIdentityPolicy(store),true);assert.equal(store.bankReconciliationDrafts.D1.matchingPolicy,'strict_identity_v3');assert.deepEqual(store.bankReconciliationDrafts.D1.resolutions['bank-1'],{action:'link_existing',appId:'EX-MANUAL/PAY-001',reason:'Keep manual decision'});
  const report=store.oneTimeMigrations['require-date-amount-direction-and-party-identity-for-bank-auto-match-v3'].updatedDrafts[0];assert.deepEqual(report.removedAutomaticMatches.map(x=>[x.rowId,x.appId]),[['bank-0','EX-00032/PAY-001']]);assert.equal(report.preservedResolutionCount,1);assert.equal(report.unresolvedAfter,2,'only the unrelated FNP bank row and Kalu ledger row remain unresolved');assert.equal(report.removedAutomaticMatches.some(x=>x.appId==='EX-00120/PAY-001'),false,'a previously confirmed bank reference stays matched');assert.equal(store.auditLog.at(-1).action,'BANK_AUTO_MATCH_POLICY_UPDATED');assert.equal(applyStrictReconciliationIdentityPolicy(store),false);
});

test('Kalu vendor aliases merge within SANKI while preserving transactions, credits and SAMAST',()=>{
  const store={
    expenses:{
      'EX-KALU':{id:'EX-KALU',nature:'SANKI',status:'partially_paid',vendor:'Kalu flower',amount:720,paidAmount:400},
      'EX-VIJAY':{id:'EX-VIJAY',nature:'SANKI',status:'approved',vendor:'Vijay',amount:160,paidAmount:0},
      'EX-VIJAY-KUMAR':{id:'EX-VIJAY-KUMAR',nature:'SANKI',status:'approved',vendor:'Vijay Kumar',amount:380,paidAmount:0},
      'EX-SAMAST':{id:'EX-SAMAST',nature:'SAMAST',status:'approved',vendor:'Vijay Kumar',amount:99,paidAmount:0}
    },
    vendors:{'kalu flower':{name:'Kalu flower'},vijay:{name:'Vijay'},'vijay kumar':{name:'Vijay Kumar'}},vendorsByNature:{SAMAST:{'vijay kumar':{name:'Vijay Kumar'}}},
    vendorOpeningPayables:[{id:'VOP-1',nature:'SANKI',vendor:'Vijay',amount:100,paidAmount:100}],vendorAdvances:[{id:'VADV-1',nature:'SANKI',vendor:'Kalu flower',amount:218,remainingAmount:18}],
    bankReconciliationDrafts:{D1:{id:'D1',nature:'SANKI',resolutions:{'bank-1':{action:'vendor_advance_split',vendor:'Vijay Kumar'}}}},oneTimeMigrations:{},auditLog:[],auditSeq:0
  };
  assert.equal(applyKaluFlowersFruitsVendorMerge(store),true);
  assert.equal(applyKaluFlowersFruitsVendorMerge(store),false,'the production merge is idempotent');
  assert.equal(store.expenses['EX-KALU'].vendor,'Kalu Flowers & Fruits');assert.equal(store.expenses['EX-VIJAY'].vendor,'Kalu Flowers & Fruits');assert.equal(store.expenses['EX-VIJAY-KUMAR'].vendor,'Kalu Flowers & Fruits');
  assert.equal(store.expenses['EX-SAMAST'].vendor,'Vijay Kumar');assert.equal(store.vendorsByNature.SAMAST['vijay kumar'].name,'Vijay Kumar');
  assert.equal(store.vendorOpeningPayables[0].vendor,'Kalu Flowers & Fruits');assert.equal(store.vendorAdvances[0].vendor,'Kalu Flowers & Fruits');assert.equal(store.bankReconciliationDrafts.D1.resolutions['bank-1'].vendor,'Kalu Flowers & Fruits');
  assert.deepEqual(Object.keys(store.vendors),['kalu flowers & fruits']);assert.equal(store.oneTimeMigrations['merge-sanki-vijay-vijay-kumar-kalu-flower-into-kalu-flowers-fruits-v1'].result.after.outstanding,842);
  assert.equal(store.auditLog.filter(x=>x.action==='VENDOR_MERGED').length,3);
});

test('owner-confirmed Axis 3645 cases preserve unrelated reconciliation progress and post exact ledger effects',()=>{
  const account='Prashant Axis 3645',paid=(id,date,vendor,amount)=>({id,date,nature:'SANKI',status:'paid',approvedAt:date+'T10:00:00Z',vendor,particulars:vendor,amount,paidAmount:amount,payments:[{id:'PAY-001',date,amount,account}]}),store={
    expenses:{
      'EX-PERSONAL-HARYANA':{id:'EX-PERSONAL-HARYANA',date:'2026-08-22',nature:'PERSONAL',status:'paid',approvedAt:'2026-08-22T10:00:00Z',vendor:'Haryana Trading Company',particulars:'Owner purchase',amount:6560,paidAmount:6560,paidAlready:true,fundedBy:'claimant',personalPaidAmount:6560,reimbursementStatus:'not_applicable',payments:[{id:'PAY-001',date:'2026-08-22',amount:6560,account:'ICICI Bank 0993',personalFunds:true}]},
      'EX-00031':paid('EX-00031','2026-08-24','FNP',100),'EX-00038':paid('EX-00038','2026-08-24','FNP',100),'EX-00032':paid('EX-00032','2026-08-24','Kalu Fruits and Flowers',200),
      'EX-00073':paid('EX-00073','2026-08-25','Kalu Fruits and Flowers',100),'EX-00077':paid('EX-00077','2026-08-26','Kalu Fruits and Flowers',100),
      'EX-00095':{id:'EX-00095',date:'2026-08-27',nature:'SANKI',status:'approved',approvedAt:'2026-08-27T10:00:00Z',vendor:'Kalu Fruits and Flowers',particulars:'Fruit',amount:160,paidAmount:0,payments:[]},
      'EX-00027':paid('EX-00027','2026-08-23','Alok Kumar',600),'EX-00035':paid('EX-00035','2026-08-24','Alok Kumar',600),
      'EX-00033':{id:'EX-00033',date:'2026-08-27',nature:'SANKI',status:'paid',approvedAt:'2026-08-27T10:00:00Z',amount:46,paidAmount:46,reimbursementPayments:[{id:'REIM-001',date:'2026-08-27',amount:46,account}]},
      'EX-00037':{id:'EX-00037',date:'2026-08-27',nature:'SANKI',status:'paid',approvedAt:'2026-08-27T10:00:00Z',amount:20,paidAmount:20,reimbursementPayments:[{id:'REIM-001',date:'2026-08-27',amount:20,account}]},
      'EX-00083':{id:'EX-00083',date:'2026-08-27',nature:'SANKI',status:'paid',approvedAt:'2026-08-27T10:00:00Z',amount:73,paidAmount:73,reimbursementPayments:[{id:'REIM-001',date:'2026-08-27',amount:73,account}]},
      'EX-00120':paid('EX-00120','2026-08-28','Vi Recharge',652)
    },vendors:{'kalu fruits and flowers':{name:'Kalu Fruits and Flowers'}},vendorsByNature:{PERSONAL:{}},vendorAdvances:[],oneTimeMigrations:{},auditLog:[],auditSeq:0,adjustments:[],receipts:[],openingBalances:{},openingBalancesByNature:{PERSONAL:{}},bankDateOverrides:{},transferSeq:8,adjSeq:0,
    transfers:[
      {id:'TR-00006',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Counter Cash',toAccount:account,amount:20000,date:'2026-08-26',proof:'/cash.jpg'},
      {id:'TR-00007',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Axis Bank 3448',amount:20000,date:'2026-08-26',proof:'/paytm.jpg'},
      {id:'TR-00008',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Axis Bank 3448',toAccount:account,amount:1203,date:'2026-08-26',proof:'/first.jpg'}
    ],bankReconciliationDrafts:{'BRD-CASES':{id:'BRD-CASES',account,nature:'SANKI',transactions:[
      {date:'2026-08-22',reference:'612673856994',description:'GAGAN LAM',debit:0,credit:6560},{date:'2026-08-22',reference:'623430655870',description:'HARYANATRADING CO',debit:6560,credit:0},
      {date:'2026-08-24',reference:'623647818325',description:'Ferns n petals',debit:200,credit:0},{date:'2026-08-24',reference:'623662965347',description:'Kalu Fruits',debit:418,credit:0},
      {date:'2026-08-24',reference:'623646085829',description:'ANOKHMAL BAIRWA',debit:1200,credit:0},
      {date:'2026-08-26',description:'THIRD PARTY CASH DEP',debit:0,credit:19500},{date:'2026-08-26',description:'THIRD PARTY CASH DEP',debit:0,credit:500},{date:'2026-08-26',reference:'623833323062',description:'SANKI THE CRAZY ATTIR',debit:20000,credit:0},
      {date:'2026-08-26',description:'TPARTY TRAN BHARAT SAMAST GARMENTS',debit:0,credit:1203},{date:'2026-08-26',description:'TPARTY TRAN BHARAT SAMAST GARMENTS',debit:0,credit:1203},
      {date:'2026-08-26',reference:'623818860235',description:'SHIVAM KUMAR',debit:139,credit:0},{date:'2026-08-27',reference:'660545756771',description:'Euronet Services Indi',debit:651.90,credit:0},
      {date:'2026-08-28',reference:'KEEP',description:'Previously resolved',debit:50,credit:0}
    ],summary:{from:'2026-08-22',to:'2026-08-28'},resolutions:{'bank-12':{action:'exclude',reason:'Keep me'}},matchingPolicy:'strict_identity_v2'}}
  };
  assert.equal(applyOwnerConfirmedAxis3645Cases(store),true);
  assert.deepEqual(store.bankReconciliationDrafts['BRD-CASES'].resolutions['bank-12'],{action:'exclude',reason:'Keep me'});
  const personal=store.expenses['EX-PERSONAL-HARYANA'],personalTransfer=store.transfers.find(x=>x.ownerConfirmedMigration&&x.classification==='reimbursement');assert.equal(personal.payments[0].account,account);assert.equal(personal.nature,'PERSONAL');assert.equal(personalTransfer.fromAccount,'ICICI Bank 0993');assert.equal(personalTransfer.toAccount,account);
  const advance=store.vendorAdvances[0];assert.equal(advance.amount,218);assert.equal(advance.remainingAmount,18);assert.deepEqual(advance.applications.map(x=>[x.expenseId,x.amount]),[['EX-00073',100],['EX-00077',100]]);assert.equal(advance.reclassifiedPayments.length,2);assert.equal(store.expenses['EX-00073'].payments.length,0);assert.equal(store.expenses['EX-00077'].payments.length,0);assert.equal(store.expenses['EX-00073'].paidAmount,100);assert.equal(store.expenses['EX-00077'].paidAmount,100);assert.equal(store.expenses['EX-00095'].paidAmount,0);
  assert.equal(store.transfers.find(x=>x.id==='TR-00006').amount,19500);assert.ok(store.transfers.some(x=>x.fromAccount==='Counter Cash'&&x.toAccount===account&&x.amount===500));assert.equal(store.transfers.find(x=>x.id==='TR-00007').toAccount,'Paytm Settlement Clearing');
  assert.equal(store.transfers.filter(x=>x.fromAccount==='Axis Bank 3448'&&x.toAccount===account&&x.amount===1203).length,2);assert.equal(store.adjustments.find(x=>x.bankReference==='660545756771').amount,.10);
  assert.deepEqual(store.bankReconciliationDrafts['BRD-CASES'].resolutions['bank-10'].appIds,['EX-00033/REIM-001','EX-00037/REIM-001','EX-00083/REIM-001']);
  assert.equal(applyOwnerConfirmedAxis3645Cases(store),false,'all seven corrections are idempotent');
});

function invoke(method, routePath, { body = {}, params = {}, query = {}, role = 'claimant', username = '', permissions = {} } = {}) {
  if(method==='POST'&&routePath==='/api/expenses'&&!Object.prototype.hasOwnProperty.call(body,'vendorPhone'))body={...body,vendorPhone:'+91 9876543210'};
  if(method==='POST'&&routePath==='/api/expenses'&&!Object.prototype.hasOwnProperty.call(body,'particulars'))body={...body,particulars:'Test expense particulars'};
  const layer = router.stack.find(item => item.route && item.route.path === routePath && item.route.methods[method.toLowerCase()]);
  assert.ok(layer, `route exists: ${method} ${routePath}`);
  const req = {
    body, params, query,
    headers: { 'user-agent':'SANKI Test Mobile', 'x-forwarded-for':'203.0.113.10' },
    get(name) { return this.headers[String(name).toLowerCase()] || ''; },
    ip: '203.0.113.10',
    user: { username: username||(role === 'claimant' ? 'arshpreet' : (role === 'admin' ? 'prashant' : role + '-user')), role, roles: [role], permissions }
  };
  let status = 200;
  let result;
  const res = {
    status(code) { status = code; return this; },
    json(value) { result = value; return this; },
    end() { return this; },
    sendFile() { return this; }
  };
  layer.route.stack[0].handle(req, res, () => {
    throw new Error(`unexpected next() for ${method} ${routePath}`);
  });
  return { status, body: result };
}

test('every web expense logger must provide a valid vendor phone number',()=>{
  const common={nature:'SANKI',ledger:'FOOD EXPENSE',vendor:'Phone Required Vendor',particulars:'Office supplies',amount:100,billPhoto:'/api/expenses/photo/phone-bill.jpg',paymentType:'Cash'};
  for(const role of ['claimant','admin','owner']){
    const missing=invoke('POST','/api/expenses',{role,body:{...common,vendorPhone:''}});assert.equal(missing.status,400);assert.match(missing.body.error,/vendor phone/i);
    const short=invoke('POST','/api/expenses',{role,body:{...common,vendorPhone:'+91 12345'}});assert.equal(short.status,400);assert.match(short.body.error,/at least 10 digits/i);
  }
  const valid=invoke('POST','/api/expenses',{body:{...common,vendorPhone:'98765 43210'}});assert.equal(valid.status,200);assert.equal(valid.body.expense.vendorPhone,'+919876543210');
  const html=fs.readFileSync(path.join(__dirname,'../public/expenses.html'),'utf8');assert.match(html,/id="f_vendorphone"[^>]*value="\+91"/);assert.match(html,/vendorPhone:vendorPhone/);
});

test('particulars are mandatory for submission, approval, editing and reconciliation decisions',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.readFileSync(file,'utf8');
  try{
  const blank=invoke('POST','/api/expenses',{body:{nature:'SANKI',vendor:'Required Particulars Vendor',particulars:'   ',amount:100,billPhoto:'/api/expenses/photo/particulars.jpg',paymentType:'Cash'}});
  assert.equal(blank.status,400);assert.match(blank.body.error,/particulars.*required/i);

  const created=invoke('POST','/api/expenses',{role:'owner',body:{nature:'SANKI',ledger:'FOOD EXPENSE',vendor:'Required Particulars Vendor',particulars:'Reviewed supplies purchase',amount:100,billPhoto:'/api/expenses/photo/particulars.jpg',paymentType:'Cash'}});
  assert.equal(created.status,200,JSON.stringify(created.body));
  assert.equal(invoke('POST','/api/expenses/:id',{role:'owner',params:{id:created.body.expense.id},body:{particulars:'   '}}).status,400);
  const stored=JSON.parse(fs.readFileSync(file,'utf8'));stored.expenses[created.body.expense.id].particulars='';fs.writeFileSync(file,JSON.stringify(stored));
  const blockedApproval=invoke('POST','/api/expenses/:id/approve',{role:'owner',params:{id:created.body.expense.id},body:{expectedStatus:'pending'}});
  assert.equal(blockedApproval.status,400);assert.match(blockedApproval.body.error,/particulars.*required/i);

  const draftId='BRD-PARTICULARS-REQUIRED',latest=JSON.parse(fs.readFileSync(file,'utf8'));latest.bankReconciliationDrafts=latest.bankReconciliationDrafts||{};latest.bankReconciliationDrafts[draftId]={id:draftId,nature:'SANKI',account:'Axis Bank 3448',transactions:[{date:'2098-01-01',description:'Manual review',reference:'PART-1',debit:25,credit:0,balance:0}],summary:{from:'2098-01-01',to:'2098-01-01',openingBalance:25,closingBalance:0,totalDebits:25,totalCredits:0,validated:true},resolutions:{},createdBy:'owner-user'};fs.writeFileSync(file,JSON.stringify(latest));
  const blockedDecision=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId,rowId:'bank-0',action:'exclude',particulars:'   '}});
  assert.equal(blockedDecision.status,400);assert.match(blockedDecision.body.error,/particulars.*required/i);
  const savedDecision=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId,rowId:'bank-0',action:'exclude',particulars:'Duplicate bank row already recorded in the ledger'}});
  assert.equal(savedDecision.status,200,JSON.stringify(savedDecision.body));assert.equal(JSON.parse(fs.readFileSync(file,'utf8')).bankReconciliationDrafts[draftId].resolutions['bank-0'].particulars,'Duplicate bank row already recorded in the ledger');

  const html=fs.readFileSync(path.join(__dirname,'../public/expenses.html'),'utf8');assert.match(html,/id="f_part" required/);assert.match(html,/id="approveParticulars"[^>]*required/);assert.match(html,/Particulars — required/);assert.match(html,/particulars:remark/);
  }finally{fs.writeFileSync(file,baseline);}
});

// Direct post-finalization helper tests retain the same per-row provenance
// created by the real finalize route; an unfinished draft is not bank evidence.
function retainFinalizedFixtureRows(draft) {
  const file=path.join(tempDir,'expenses.json'),store=JSON.parse(fs.readFileSync(file,'utf8'));
  store.bankStatements=store.bankStatements||{};
  const bookKey=draft.nature==='PERSONAL'&&draft.account!=='IndusInd Bank 7883'?'PERSONAL|'+draft.account:draft.account;
  const book=store.bankStatements[bookKey]||(store.bankStatements[bookKey]={transactions:{},imports:[]});
  book.transactions=book.transactions||{};book.imports=book.imports||[];
  const importId='BST-FIXTURE-'+draft.id,dates=(draft.transactions||[]).map(row=>row.date).sort();
  if(!book.imports.some(record=>record.draftId===draft.id))book.imports.push({id:importId,draftId:draft.id,
    from:draft.summary&&draft.summary.from||dates[0],to:draft.summary&&draft.summary.to||dates.at(-1),
    rows:(draft.transactions||[]).length,finalizedAt:new Date().toISOString(),reconciliationRows:[]});
  (draft.transactions||[]).forEach((row,index)=>{
    const existing=Object.entries(book.transactions).find(([,value])=>value.date===row.date&&value.reference===row.reference&&
      Number(value.debit||0)===Number(row.debit||0)&&Number(value.credit||0)===Number(row.credit||0)&&value.balance===row.balance);
    const key=existing?existing[0]:draft.id+'-'+index;
    book.transactions[key]={...row,id:existing&&existing[1].id||'BTX-FIXTURE-'+draft.id+'-'+index,
      firstSeenImport:importId,lastSeenImport:importId,reconciliationDraftId:draft.id,reconciliationDraftRowIndex:index};
  });
  fs.writeFileSync(file,JSON.stringify(store));
}

// Historical-book scenarios still use the ordinary claimant submission path.
// An Owner then records the historical bill date through the authorized edit
// workflow; none of these fixtures grant a claimant backdating permission.
function historicalClaim(options) {
  const input=options||{},body=input.body||{},date=body.date;
  if(input.role&&input.role!=='claimant')return invoke('POST','/api/expenses',input);
  // For an already-paid historical bill, the Owner must log both historical
  // bill and payment dates together; editing the bill date must not rewrite
  // the original payment movement date.
  if(body.paidAlready){
    const config=invoke('GET','/api/expenses/config',{role:'owner'}).body;
    const ledger=config.ledgersByNature[body.nature||'SANKI'][0].name;
    return invoke('POST','/api/expenses',{role:'owner',username:input.username||'arshpreet',body:{...body,ledger}});
  }
  const made=invoke('POST','/api/expenses',{...input,body:{...body,date:indiaBusinessDate()}});
  assert.equal(made.status,200,JSON.stringify(made.body));
  const edited=invoke('POST','/api/expenses/:id',{role:'owner',params:{id:made.body.expense.id},body:{date}});
  assert.equal(edited.status,200,JSON.stringify(edited.body));
  return edited;
}

function invokeThroughRouter(method, routePath, { body = {}, query = {}, role = 'claimant', username = '' } = {}) {
  const req = {
    method, path: routePath, url: routePath, originalUrl: routePath, baseUrl: '', body, query,
    headers: { 'user-agent':'SANKI Test Mobile', 'x-forwarded-for':'203.0.113.10' },
    get(name) { return this.headers[String(name).toLowerCase()] || ''; },
    ip: '203.0.113.10',
    user: { username: username||(role === 'claimant' ? 'arshpreet' : (role === 'admin' ? 'prashant' : role + '-user')), role, roles: [role] }
  };
  let status = 200, result, completed = false, failure;
  const headers = {};
  const res = {
    statusCode: 200, headersSent: false,
    status(code) { status = code; this.statusCode = code; return this; },
    setHeader(name,value) { headers[String(name).toLowerCase()] = value; },
    getHeader(name) { return headers[String(name).toLowerCase()]; },
    removeHeader(name) { delete headers[String(name).toLowerCase()]; },
    json(value) { result = value; completed = true; this.headersSent = true; return this; },
    send(value) { result = value; completed = true; this.headersSent = true; return this; },
    end(value) { result = value; completed = true; this.headersSent = true; return this; }
  };
  router.handle(req,res,error=>{failure=error;completed=true;});
  if(failure)throw failure;
  assert.equal(completed,true,`router completed: ${method} ${routePath}`);
  return { status, body: result };
}

function invokeThroughRouterAsync(method, routePath, { body = {}, query = {}, role = 'claimant', username = '' } = {}) {
  return new Promise((resolve,reject)=>{
    const req={method,path:routePath,url:routePath,originalUrl:routePath,baseUrl:'',body,query,headers:{'user-agent':'SANKI Test Mobile','x-forwarded-for':'203.0.113.10'},get(name){return this.headers[String(name).toLowerCase()]||'';},ip:'203.0.113.10',user:{username:username||(role==='claimant'?'arshpreet':(role==='admin'?'prashant':role+'-user')),role,roles:[role]}};
    let status=200,done=false;const finish=value=>{if(done)return;done=true;resolve({status,body:value});},headers={},res={statusCode:200,headersSent:false,status(code){status=code;this.statusCode=code;return this;},setHeader(name,value){headers[String(name).toLowerCase()]=value;},getHeader(name){return headers[String(name).toLowerCase()];},removeHeader(name){delete headers[String(name).toLowerCase()];},json(value){this.headersSent=true;finish(value);return this;},send(value){this.headersSent=true;finish(value);return this;},end(value){this.headersSent=true;finish(value);return this;}};
    router.handle(req,res,error=>{if(error)reject(error);else finish(undefined);});
  });
}

test('owner can bulk classify historical PERSONAL statement rows only for the three approved accounts',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(file)?fs.readFileSync(file):null,stored=baseline?JSON.parse(baseline):{},account='ICICI Bank 0993',id='BRD-PERSONAL-HISTORICAL';
  stored.expenses={};stored.customLedgers={'Current Personal Category':{nature:'PERSONAL',active:true}};stored.transfers=[];stored.receipts=[];stored.adjustments=[];stored.vendorAdvances=[];stored.bankStatements={};stored.bankDateOverrides={};stored.openingBalancesByNature={PERSONAL:{[account]:20000,'ICICI Bank 0992':5000}};stored.bankReconciliationDrafts={[id]:{id,account,nature:'PERSONAL',transactions:[
    {date:'2098-07-01',description:'Restaurant payment',reference:'HIST-D1',debit:500,credit:0,balance:19500},
    {date:'2098-07-01',description:'Pharmacy payment',reference:'HIST-D2',debit:300,credit:0,balance:19200},
    {date:'2098-07-02',description:'Tenant rent',reference:'HIST-C1',debit:0,credit:10000,balance:29200},
    {date:'2098-07-03',description:'Own account transfer',reference:'HIST-C2',debit:0,credit:2500,balance:31700},
    {date:'2098-07-04',description:'Restaurant second payment',reference:'HIST-D3',debit:200,credit:0,balance:31500},
    {date:'2098-07-05',description:'Hotel guest payment',reference:'HIST-C3',debit:0,credit:800,balance:32300}
  ],summary:{from:'2098-07-01',to:'2098-07-05',openingBalance:20000,closingBalance:32300,totalDebits:1000,totalCredits:13300,validated:true},resolutions:{},matchingPolicy:'strict_identity_v2',createdBy:'owner-user',createdAt:new Date().toISOString(),expiresAt:'2099-01-01T00:00:00.000Z'}};
  fs.writeFileSync(file,JSON.stringify(stored));
  try{
    assert.equal(invoke('POST','/api/expenses/bank-statements/personal-historical-bulk',{role:'admin',body:{draftId:id,rowIds:['bank-0'],direction:'debit',category:'Food & Dining'}}).status,403,'Prashant cannot use the owner recovery tool');
    const debits=invoke('POST','/api/expenses/bank-statements/personal-historical-bulk',{role:'owner',body:{draftId:id,rowIds:['bank-0','bank-1'],direction:'debit',category:'Food & Dining',vendor:'Test Food Vendor',vendorSourceNature:'SAMAST'}});assert.equal(debits.status,200,JSON.stringify(debits.body));assert.equal(debits.body.created,2);const suggested=debits.body.rows.find(x=>x.id==='bank-4').personalSuggestion;assert.deepEqual([suggested.vendor,suggested.category,suggested.vendorSourceNature],['Test Food Vendor','Food & Dining','SAMAST']);
    let after=JSON.parse(fs.readFileSync(file));assert.equal(Object.keys(after.expenses).length,2);assert.equal(Object.values(after.expenses).every(x=>x.nature==='PERSONAL'&&x.ledger==='Food & Dining'&&x.status==='paid'&&x.reconciliationSource.vendorSourceNature==='SAMAST'),true);assert.deepEqual(Object.values(after.expenses).map(x=>x.amount).sort((a,b)=>a-b),[300,500]);assert.equal(Object.values(after.vendorsByNature.SAMAST||{}).some(v=>v.name==='Test Food Vendor'),true,'the selected vendor list records the approved historical vendor');
    assert.equal(invoke('POST','/api/expenses/bank-statements/personal-historical-bulk',{role:'owner',body:{draftId:id,rowIds:['bank-4'],direction:'debit',category:'Current Personal Category',vendor:'Unsafe Vendor',vendorSourceNature:'OTHER'}}).status,400,'vendor source must be one of the three accounting lists');
    const currentCatalogueCategory=invoke('POST','/api/expenses/bank-statements/personal-historical-bulk',{role:'owner',body:{draftId:id,rowIds:['bank-4'],direction:'debit',category:'Current Personal Category',vendor:'Current Catalogue Vendor'}});assert.equal(currentCatalogueCategory.status,200,JSON.stringify(currentCatalogueCategory.body));
    after=JSON.parse(fs.readFileSync(file));assert.equal(after.expenses[currentCatalogueCategory.body.expenses[0].id].ledger,'Current Personal Category');
    const rent=invoke('POST','/api/expenses/bank-statements/personal-historical-bulk',{role:'owner',body:{draftId:id,rowIds:['bank-2'],direction:'credit',creditKind:'rental_income'}});assert.equal(rent.status,200,JSON.stringify(rent.body));after=JSON.parse(fs.readFileSync(file));const recoveredReceipt=after.receipts.find(x=>x.historicalBulk);assert.ok(recoveredReceipt);assert.deepEqual([recoveredReceipt.receiptType,recoveredReceipt.category,recoveredReceipt.amount],['rental_income','Rental Income',10000]);
    const transfer=invoke('POST','/api/expenses/bank-statements/personal-historical-bulk',{role:'owner',body:{draftId:id,rowIds:['bank-3'],direction:'credit',creditKind:'internal_transfer',fromAccount:'ICICI Bank 0992'}});assert.equal(transfer.status,200,JSON.stringify(transfer.body));after=JSON.parse(fs.readFileSync(file));const recoveredTransfer=after.transfers.find(x=>x.historicalBulk);assert.ok(recoveredTransfer);assert.deepEqual([recoveredTransfer.fromAccount,recoveredTransfer.toAccount,recoveredTransfer.amount],['ICICI Bank 0992','ICICI Bank 0993',2500]);
    after=JSON.parse(fs.readFileSync(file));after.bankReconciliationDrafts.HOTEL={...after.bankReconciliationDrafts[id],id:'HOTEL',account:'ICICI Bank 0992',resolutions:{}};fs.writeFileSync(file,JSON.stringify(after));
    const hotel=invoke('POST','/api/expenses/bank-statements/personal-historical-bulk',{role:'owner',body:{draftId:'HOTEL',rowIds:['bank-5'],direction:'credit',creditKind:'sewak_park_hotel_income'}});assert.equal(hotel.status,200,JSON.stringify(hotel.body));after=JSON.parse(fs.readFileSync(file));const hotelReceipt=after.receipts.find(x=>x.category==='Sewak Park Hotel Income');assert.ok(hotelReceipt);assert.deepEqual([hotelReceipt.receiptType,hotelReceipt.hotelName,hotelReceipt.hotelLocation,hotelReceipt.incomeSource,hotelReceipt.amount],['hotel_income','Sewak Park Hotel','Sewak Park','hotel_business',800]);
    assert.equal(invoke('POST','/api/expenses/bank-statements/personal-historical-bulk',{role:'owner',body:{draftId:id,rowIds:['bank-2'],direction:'credit',creditKind:'home_received'}}).status,409,'a resolved row cannot be posted twice');
    after.bankReconciliationDrafts.BAD={...after.bankReconciliationDrafts[id],id:'BAD',account:'Gagan Personal Cash',resolutions:{}};fs.writeFileSync(file,JSON.stringify(after));assert.equal(invoke('POST','/api/expenses/bank-statements/personal-historical-bulk',{role:'owner',body:{draftId:'BAD',rowIds:['bank-0'],direction:'debit',category:'Food & Dining'}}).status,403);
  }finally{if(baseline)fs.writeFileSync(file,baseline);else fs.rmSync(file,{force:true});}
});

test('historical PERSONAL bulk controls expose the five credit choices and approved account scope',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  ['Sewak Park Hotel income','Rental income','Personal income','Transfer from other account','Home received','Other personal received'].forEach(label=>assert.match(html,new RegExp(label)));
  assert.match(html,/personal-historical-bulk/);assert.match(html,/0993, 0992 and 7883/);assert.match(html,/cfg&&cfg\.canManagePersonalAccounting&&\(bankNature==='PERSONAL'\|\|bankEntityTaggingActive\(\)\)/);assert.match(html,/Suggested groups:/);assert.match(html,/Possible:/);
  assert.match(html,/<select id="phVendorSourceNature"><option value="PERSONAL">PERSONAL<\/option><option value="SAMAST">SAMAST<\/option><option value="SANKI">SANKI<\/option><\/select>/);
  assert.match(html,/id="phVendor"[^>]*autocomplete="off"[^>]*role="combobox"[^>]*aria-controls="phVendorSuggestions"/);assert.match(html,/id="phVendorDropdown"/);assert.match(html,/id="phVendorSuggestions"[^>]*role="listbox"/);assert.match(html,/bindVendorPicker\('phVendor'\)/);assert.match(html,/vendorSourceNature:el\('phVendorSourceNature'\)\.value/);
  ['personalSelectAllDebits','personalSelectAllCredits','personalHistoricalDebits','personalHistoricalCredits'].forEach(id=>assert.match(html,new RegExp('<button type="button"[^>]+id="'+id+'"')));
  assert.match(html,/personalSelectAllCredits'\)\.onclick=function\(event\)\{if\(event\)event\.preventDefault\(\)/);
  assert.match(html,/querySelectorAll\('table'\)\)\.find\(function\(candidate\).*openBankReview\(/s,'bulk selection must target the reconciliation table, not the carry-forward table above it');
});

test('Prashant personal funding is linked to repayments without creating income or an expense',()=>{
  const fundingBody={account:'IndusInd Bank 8181',amount:5000,date:'2026-09-16',reference:'PF-TEST-IN-001',bankName:'Test Bank',last4:'4321',note:'Temporary business funding',proof:'/api/expenses/photo/funding-test.jpg'};
  assert.equal(invoke('POST','/api/expenses/prashant-funding',{role:'claimant',body:fundingBody}).status,403);
  assert.equal(invoke('POST','/api/expenses/prashant-funding',{role:'owner',body:{...fundingBody,note:'   '}}).status,400);
  const created=invoke('POST','/api/expenses/prashant-funding',{role:'owner',body:fundingBody});assert.equal(created.status,200);
  const id=created.body.funding.id;assert.equal(created.body.funding.due,5000);
  assert.equal(invoke('POST','/api/expenses/prashant-funding',{role:'admin',body:fundingBody}).status,409);
  const prashantFunding=invoke('POST','/api/expenses/prashant-funding',{role:'admin',body:{...fundingBody,amount:100,reference:'PF-TEST-IN-002'}});
  assert.equal(prashantFunding.status,200);
  const incoming=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'IndusInd Bank 8181',from:'2026-09-16',to:'2026-09-17'}}).body;
  assert.equal(incoming.entries.find(x=>x.id===id).credit,5000);
  const repaymentBody={account:'Prashant Axis 3645',amount:3000,date:'2026-09-17',reference:'PF-TEST-OUT-001',note:'Repayment of temporary funding',proof:'/api/expenses/photo/repay-test.jpg'};
  assert.equal(invoke('POST','/api/expenses/prashant-funding/:id/repay',{role:'claimant',params:{id},body:repaymentBody}).status,403);
  assert.equal(invoke('POST','/api/expenses/prashant-funding/:id/repay',{role:'owner',params:{id},body:{...repaymentBody,note:'   '}}).status,400);
  const repaid=invoke('POST','/api/expenses/prashant-funding/:id/repay',{role:'owner',params:{id},body:repaymentBody});assert.equal(repaid.status,200);assert.equal(repaid.body.due,2000);
  const prashantRepayment=invoke('POST','/api/expenses/prashant-funding/:id/repay',{role:'admin',params:{id},body:{...repaymentBody,amount:500,reference:'PF-TEST-OUT-003'}});
  assert.equal(prashantRepayment.status,200);assert.equal(prashantRepayment.body.due,1500);
  assert.equal(invoke('POST','/api/expenses/prashant-funding/:id/repay',{role:'admin',params:{id},body:{...repaymentBody,amount:3001,reference:'PF-TEST-OUT-002'}}).status,400);
  const list=invoke('GET','/api/expenses/prashant-funding',{role:'owner'}).body;assert.equal(list.rows.find(x=>x.id===id).due,1500);
  assert.equal(invoke('GET','/api/expenses/prashant-funding',{role:'admin'}).body.rows.find(x=>x.id===id).due,1500);
  const outgoing=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Prashant Axis 3645',from:'2026-09-16',to:'2026-09-17'}}).body;
  assert.equal(outgoing.entries.find(x=>x.id===id+'/'+repaid.body.repayment.id).debit,3000);
});

test('owner workbook restores the six missing Cash Counter transfers exactly once',()=>{
  const store={transfers:[],transferSeq:10,oneTimeMigrations:{},auditLog:[],auditSeq:0};
  assert.equal(applyCashCounterMissingEntries(store),true);
  assert.deepEqual(store.transfers.map(x=>[x.date,x.fromAccount,x.toAccount,x.amount]),[
    ['2026-09-12','Counter Cash','Gagan Sir Cash',1000],
    ['2026-09-13','Counter Cash','Gagan Sir Cash',35000],
    ['2026-09-15','Counter Cash','Gagan Sir Cash',8000],
    ['2026-09-16','Gagan Sir Cash','Counter Cash',43000],
    ['2026-09-16','Counter Cash','Axis Bank 3448',43000],
    ['2026-09-19','Counter Cash','Axis Bank 3448',29000]
  ]);
  assert.equal(store.transfers.reduce((n,x)=>n+(x.toAccount==='Counter Cash'?x.amount:0)-(x.fromAccount==='Counter Cash'?x.amount:0),0),-73000);
  assert.equal(store.auditLog.filter(x=>x.action==='HISTORICAL_TRANSFER_RESTORED').length,6);
  assert.equal(applyCashCounterMissingEntries(store),false);
  assert.equal(store.transfers.length,6);
});

test('Axis 3448 bank truth corrects and restores missing Paytm clearing settlements',()=>{
  const store={paytmSettlements:[{id:'PTM-HIST-20260826',date:'2026-08-26',bankAccount:'Axis Bank 3448',netAmount:16852.68,grossAmount:17445,chargeAmount:592.32}],oneTimeMigrations:{},auditLog:[],auditSeq:0};
  assert.equal(applyAxis3448PaytmBankTruthSettlements(store),true);
  const corrected=store.paytmSettlements.find(x=>x.id==='PTM-HIST-20260826');
  assert.deepEqual([corrected.date,corrected.netAmount,corrected.grossAmount,corrected.chargeAmount,corrected.bankReference],['2026-08-26',16148.68,17093,944.32,'PB0309232845']);
  assert.deepEqual(store.paytmSettlements.filter(x=>x.bankTruthOnly).map(x=>[x.date,x.netAmount,x.bankReference]),[
    ['2026-08-28',7343.38,'PB0310004852'],['2026-08-29',1750,'PB0310361017'],['2026-08-30',9307.83,'PB0310731873'],['2026-08-31',9836.26,'PB0311085285'],['2026-09-01',10706,'PB0311463599'],['2026-09-02',3998,'PB0311837377']
  ]);
  assert.equal(store.paytmSettlements.filter(x=>x.bankTruthOnly).every(x=>x.grossAmount===x.netAmount&&x.chargeAmount===0),true,'unknown gross receipts and fees are not invented');
  assert.equal(applyAxis3448PaytmBankTruthSettlements(store),false);
  assert.equal(store.paytmSettlements.length,7);
});

test('every Axis Paytm credit automatically stages one exact clearing counterpart',()=>{
  const store={paytmSettlements:[],auditLog:[],auditSeq:0},draft={id:'BRD-FUTURE',nature:'SANKI',account:'Axis Bank 3448',createdBy:'prashant',transactions:[
    {date:'2026-09-04',description:'IFT/PB0312600074/PAYTM PAYMENTS SERVICES LIMITED/0/',reference:'PB0312600074',credit:16808.51,debit:0},
    {date:'2026-09-07',description:'IFT/PB0313706482/PAYTM PAYMENTS SERVICES LIMITED/0/',reference:'PB0313706482',credit:10995,debit:0},
    {date:'2026-09-07',description:'NEFT/WHITE WIZARD TECHNOLOGIES',reference:'IN22625011513083',credit:2447,debit:0}
  ]};
  assert.equal(stagePaytmSettlementsFromAxisDraft(store,draft),2);
  assert.deepEqual(store.paytmSettlements.map(x=>[x.date,x.netAmount,x.bankReference,x.bankTruthOnly,x.provisional]),[
    ['2026-09-04',16808.51,'PB0312600074',true,true],['2026-09-07',10995,'PB0313706482',true,true]
  ]);
  assert.equal(stagePaytmSettlementsFromAxisDraft(store,draft),0,'reloading the same statement cannot duplicate settlements');
  assert.equal(store.paytmSettlements.some(x=>x.bankReference==='IN22625011513083'),false,'Velocity receipts remain separate from Paytm');
});

test('owner Paytm summary restores every missing settlement without duplicating an existing bank payout',()=>{
  const store={paytmSettlements:[{id:'PTM-EXISTING',date:'2026-08-22',bankAccount:'Axis Bank 3448',netAmount:14755.36,grossAmount:15295,chargeAmount:539.64}],paytmPayoutPostings:[],paytmVerifiedSettlements:[],oneTimeMigrations:{},auditLog:[],auditSeq:0};
  assert.equal(applyHistoricalPaytmSettlementSummary(store),true);
  assert.equal(store.paytmSettlements.length,6);
  const restored=store.paytmSettlements.find(x=>x.id==='PTM-HIST-20260905');
  assert.deepEqual([restored.customerReceiptDate,restored.date,restored.grossAmount,restored.chargeAmount,restored.netAmount],['2026-09-04','2026-09-05',28639,105.31,28533.69]);
  assert.equal(store.paytmSettlements.filter(x=>x.date==='2026-08-22'&&x.netAmount===14755.36).length,1);
  assert.equal(store.auditLog.filter(x=>x.action==='PAYTM_SETTLEMENT_IMPORTED').length,5);
  assert.equal(applyHistoricalPaytmSettlementSummary(store),false);
});

test('claimant cannot submit an expense without a bill photo', async () => {
  const result = invoke('POST', '/api/expenses', { body: { ledger: 'FOOD EXPENSE', amount: 100, bill: 'handwritten' } });
  assert.equal(result.status, 400);
  assert.match(result.body.error, /Bill photo is required/);
});

test('new vendor submits immediately and approver correction becomes reusable', async () => {
  const created = invoke('POST', '/api/expenses', { body: { ledger: 'FOOD EXPENSE', vendor: 'Vender Typo', amount: 100, billPhoto: '/api/expenses/photo/bill.jpg', paymentType: 'Cash' } });
  assert.equal(created.status, 200);
  const corrected = invoke('POST', '/api/expenses/:id', { params: { id: created.body.expense.id }, body: { vendor: 'Vendor Corrected', ledger: 'FOOD EXPENSE' }, role: 'owner' });
  assert.equal(corrected.status, 200);
  const approved = invoke('POST', '/api/expenses/:id/approve', { params: { id: created.body.expense.id }, role: 'accounting' });
  assert.equal(approved.status, 200);
  const config = invoke('GET', '/api/expenses/config').body;
  assert.ok(config.vendors.includes('Vendor Corrected'));
});

test('owner and Prashant can rename or merge, while deletion remains owner-only', () => {
  invoke('POST','/api/expenses/vendors',{role:'owner',body:{nature:'SANKI',name:'Ferns N Petals'}});
  invoke('POST','/api/expenses/vendors',{role:'owner',body:{nature:'SANKI',name:'Ferns n Petal'}});
  const expense=invoke('POST','/api/expenses',{body:{vendor:'Ferns n Petal',amount:200,billPhoto:'/api/expenses/photo/bill.jpg',paymentType:'Cash'}}).body.expense;
  invoke('POST','/api/expenses/:id',{role:'owner',params:{id:expense.id},body:{ledger:'Flowers'}});
  invoke('POST','/api/expenses/:id/approve',{role:'owner',params:{id:expense.id}});
  const merged=invoke('POST','/api/expenses/vendors/manage/merge',{role:'admin',username:'prashant',body:{nature:'SANKI',sourceName:'Ferns n Petal',targetName:'Ferns N Petals'}});
  assert.equal(merged.status,200);assert.equal(merged.body.updatedExpenses,1);
  const vendors=invoke('GET','/api/expenses/vendors',{role:'owner',query:{nature:'SANKI'}}).body.vendors;
  assert.equal(vendors.filter(v=>v.name.toLowerCase().startsWith('ferns')).length,1);
  assert.equal(vendors.find(v=>v.name==='Ferns N Petals').count,1);
  const blocked=invoke('POST','/api/expenses/vendors/manage/delete',{role:'owner',body:{nature:'SANKI',name:'Ferns N Petals',reason:'cleanup'}});
  assert.equal(blocked.status,409);assert.match(blocked.body.error,/linked expense/);
  invoke('POST','/api/expenses/vendors',{role:'owner',body:{nature:'SANKI',name:'Unused Vendor'}});
  const deleted=invoke('POST','/api/expenses/vendors/manage/delete',{role:'owner',body:{nature:'SANKI',name:'Unused Vendor',reason:'duplicate created by mistake'}});
  assert.equal(deleted.status,200);
});

test('vendor ledger UI offers Delete only when its entry count is zero', () => {
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/v\.count===0\?' <button class="btn mini danger"/);
  assert.match(html,/id="vendorManageRow"/);assert.match(html,/vendorManageRow'\)\)el\('vendorManageRow'\)\.style\.display=this\.dataset\.vsource==='expense'/);
});

test('EX-00300 and EX-00301 keep their 8 September expense dates but show the actual 11 September payment date',()=>{
  const account='Prashant Axis 3645',store={expenses:{
    'EX-00300':{id:'EX-00300',nature:'SANKI',date:'2026-09-08',amount:85,payments:[{id:'PAY-001',amount:85,date:'2026-09-10',account,proof:'/proof-85.jpg'}]},
    'EX-00301':{id:'EX-00301',nature:'SANKI',date:'2026-09-08',amount:90,payments:[{id:'PAY-001',amount:90,date:'2026-09-10',account,proof:'/proof-90.jpg'}]},
    'EX-OTHER':{id:'EX-OTHER',nature:'SANKI',date:'2026-09-08',payments:[{id:'PAY-001',amount:85,date:'2026-09-10',account}]}
  },bankDateOverrides:{'EX-00300/PAY-001':{bankDate:'2026-09-10',reference:'REF-85'}},oneTimeMigrations:{},auditLog:[],auditSeq:0};
  assert.equal(applySep11PrashantReimbursementDateCorrection(store),true);
  assert.equal(store.expenses['EX-00300'].date,'2026-09-08');assert.equal(store.expenses['EX-00301'].date,'2026-09-08');
  assert.equal(store.expenses['EX-00300'].payments[0].date,'2026-09-11');assert.equal(store.expenses['EX-00301'].payments[0].date,'2026-09-11');
  assert.equal(store.expenses['EX-00300'].payments[0].proof,'/proof-85.jpg');assert.equal(store.expenses['EX-00301'].payments[0].amount,90);
  assert.equal(store.bankDateOverrides['EX-00300/PAY-001'].bankDate,'2026-09-11');assert.equal(store.bankDateOverrides['EX-00300/PAY-001'].reference,'REF-85');
  assert.equal(store.expenses['EX-OTHER'].payments[0].date,'2026-09-10');assert.equal(store.auditLog.filter(x=>x.action==='PAYMENT_DATE_CORRECTED').length,2);
  assert.equal(applySep11PrashantReimbursementDateCorrection(store),false,'the correction is idempotent');
});

test('Axis reimbursement duplicate is removed and the bank row keeps ₹2,727 plus ₹5.90 charges',()=>{
  const batchId='RB-20261013184837-6SMS',draftId='BRD-1791965772925-126037',transferId='TR-00166',account='Axis Bank 3448';
  const store={
    expenses:{
      'EX-R1':{id:'EX-R1',reimbursementPayments:[{id:'REIMB-1',batchId,account,date:'2026-10-14',amount:1200,proof:'/proof-1.jpg'}]},
      'EX-R2':{id:'EX-R2',reimbursementPayments:[{id:'REIMB-2',batchId,account,date:'2026-10-14',amount:1527,proof:'/proof-2.jpg'}]}
    },
    transfers:[{id:transferId,nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Arshpreet 1919',date:'2026-10-13',amount:2730,proof:'/transfer-proof.jpg'}],
    bankReconciliationDrafts:{[draftId]:{id:draftId,account,nature:'SANKI',transactions:[{date:'2026-10-13',description:'IMPS/P2A/628622200116/ARSHPREET SINGH ARO/X681919/INDUSINDBANKLTD/',reference:'628622200116',debit:2732.9,credit:0}],resolutions:{'bank-0':{action:'split_allocation',appId:transferId,principalAmount:2730,chargeAmount:2.9},'app-1':{action:'linked_split',appId:transferId,linkedRowId:'bank-0'}}}},
    bankDateOverrides:{[transferId]:{bankDate:'2026-10-13'}},bankReconciliationLinks:{[transferId]:{draftId,rowId:'bank-0'}},
    bankReconciliationApprovals:{BRA1:{id:'BRA1',draftId,status:'pending'}},oneTimeMigrations:{},auditLog:[],auditSeq:0
  };
  assert.equal(applyAxisArshpreetReimbursementDuplicateRepair(store),true);
  assert.equal(store.transfers.some(x=>x.id===transferId),false);
  assert.equal(store.bankDateOverrides[transferId],undefined);assert.equal(store.bankReconciliationLinks[transferId],undefined);
  const resolution=store.bankReconciliationDrafts[draftId].resolutions['bank-0'];
  assert.deepEqual({action:resolution.action,appId:resolution.appId,principalAmount:resolution.principalAmount,chargeAmount:resolution.chargeAmount,chargeCategory:resolution.chargeCategory},{action:'split_allocation',appId:batchId,principalAmount:2727,chargeAmount:5.9,chargeCategory:'BANK CHARGES'});
  assert.equal(store.bankReconciliationDrafts[draftId].resolutions['app-1'],undefined);
  assert.equal(store.bankDateOverrides[batchId].bankDate,'2026-10-13');assert.equal(store.bankDateOverrides[batchId].originalDate,'2026-10-14');assert.equal(store.bankDateOverrides[batchId].provisional,true);
  assert.equal(store.bankReconciliationApprovals.BRA1.status,'superseded');
  assert.deepEqual(store.oneTimeMigrations['repair-axis-arshpreet-reimbursement-2727-charge-5-90-remove-tr-00166-v1'].preservedExpenseIds,['EX-R1','EX-R2']);
  assert.ok(store.auditLog.some(x=>x.action==='TRANSFER_DELETED'&&x.subjectId===transferId));assert.ok(store.auditLog.some(x=>x.action==='BANK_RECONCILIATION_DUPLICATE_LINK_REPAIRED'));
  assert.equal(applyAxisArshpreetReimbursementDuplicateRepair(store),false,'the repair is idempotent');
});

test('default transaction dates use the India calendar day instead of UTC',()=>{
  assert.equal(indiaBusinessDate('2026-09-10T19:30:00.000Z'),'2026-09-11');
});

test('visually identical Shayam Mondal ledgers merge without changing transactions',()=>{
  const hidden='Shayam\u200b Mondal',store={expenses:{A:{id:'A',nature:'SANKI',vendor:'Shayam Mondal'},B:{id:'B',nature:'SANKI',vendor:hidden}},vendors:{plain:{name:'Shayam Mondal',notes:'first'},hidden:{name:hidden,notes:'second'}},vendorOpeningPayables:[],vendorAdvances:[],oneTimeMigrations:{},auditLog:[],auditSeq:0};
  assert.equal(applyShayamMondalVendorMerge(store),true);assert.equal(applyShayamMondalVendorMerge(store),false);
  assert.deepEqual(Object.keys(store.vendors),['shayam mondal']);assert.equal(store.expenses.A.vendor,'Shayam Mondal');assert.equal(store.expenses.B.vendor,'Shayam Mondal');assert.equal(store.vendors['shayam mondal'].notes,'first · second');assert.equal(store.auditLog.at(-1).action,'VENDOR_MERGED');
});

test('owner vendor maintenance uses an in-page dialog and safely supports exact bulk cleanup', () => {
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/id="vendorManageDlg"/);
  assert.match(html,/id="bulkDeleteVendors"/);
  assert.match(html,/Every ledger is rechecked against all expenses, including pending and rejected entries/);
  assert.match(html,/window\.editVendorLedger=function\(nature,name\)\{openVendorManager\('edit',nature,name\);\}/);
  assert.match(html,/window\.deleteVendorLedger=function\(nature,name\)\{openVendorManager\('delete',nature,name\);\}/);
  assert.doesNotMatch(html,/window\.deleteVendorLedger=function\(nature,name\)\{var reason=prompt/);
  assert.doesNotMatch(html,/window\.editVendorLedger=function\(nature,name\)\{var next=prompt/);
  assert.match(html,/invalid or inaccessible entity/);
});

test('vendor ledgers can sort current outstanding amounts in both directions',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/id="vf_sort"/);
  assert.match(html,/Amount: high to low/);
  assert.match(html,/Amount: low to high/);
  assert.match(html,/sort==='amount_asc'/);
  assert.match(html,/sort==='amount_desc'/);
  assert.match(html,/Number\(a\.outstanding\|\|0\)-Number\(b\.outstanding\|\|0\)/);
  assert.match(html,/Number\(b\.outstanding\|\|0\)-Number\(a\.outstanding\|\|0\)/);
});

test('Arun jiii duplicate merges into Arun jii without changing either expense',()=>{
  const store={expenses:{'EX-00132':{id:'EX-00132',nature:'SANKI',vendor:'Arun jii',amount:100,billPhoto:'/proof-a.jpg'},'EX-00123':{id:'EX-00123',nature:'SANKI',vendor:'Arun jiii',amount:200,billPhoto:'/proof-b.jpg'}},vendors:{'arun jii':{name:'Arun jii'},'arun jiii':{name:'Arun jiii'}},vendorsByNature:{SAMAST:{},PERSONAL:{}},vendorOpeningPayables:[],vendorAdvances:[],bankReconciliationDrafts:{},oneTimeMigrations:{},auditLog:[],auditSeq:0};
  assert.equal(applyArunJiiVendorMerge(store),true);assert.equal(store.expenses['EX-00132'].vendor,'Arun jii');assert.equal(store.expenses['EX-00123'].vendor,'Arun jii');assert.equal(store.expenses['EX-00132'].amount,100);assert.equal(store.expenses['EX-00123'].amount,200);assert.equal(store.vendors['arun jiii'],undefined);assert.equal(store.vendors['arun jii'].name,'Arun jii');assert.equal(applyArunJiiVendorMerge(store),false);
});

test('reconciliation timestamps display in India time while storage stays UTC', () => {
  assert.equal(indiaDisplayTimestamp('2026-09-06T16:35:00.000Z'), '2026-09-06 22:05');
  assert.equal(indiaDisplayTimestamp(''), '');
  assert.equal(indiaDisplayTimestamp('not-a-date'), 'not-a-date');
});

test('balanced date-amount policy upgrades drafts without removing manual work',()=>{
  const store={oneTimeMigrations:{},auditLog:[],auditSeq:0,bankReconciliationDrafts:{D1:{id:'D1',account:'ICICI Bank 0993',nature:'PERSONAL',transactions:[],summary:{},matchingPolicy:'strict_identity_v3',resolutions:{'bank-1':{action:'exclude',reason:'Keep reviewed row'}},matchingExclusions:{'bank-2':{reason:'Known false match'}}}},adjustments:[],vendorAdvances:[],receipts:[],transfers:[],receivables:{},vendorOpeningPayables:[],paytmSettlements:[],expenses:{},bankStatements:{},bankDateOverrides:{},openingBalancesByNature:{PERSONAL:{}}};
  assert.equal(applyBalancedDateAmountReconciliationPolicy(store),true);assert.equal(store.bankReconciliationDrafts.D1.matchingPolicy,'balanced_date_amount_v5');assert.deepEqual(store.bankReconciliationDrafts.D1.resolutions['bank-1'],{action:'exclude',reason:'Keep reviewed row'});assert.deepEqual(store.bankReconciliationDrafts.D1.matchingExclusions['bank-2'],{reason:'Known false match'});assert.equal(store.oneTimeMigrations['auto-match-balanced-same-date-amount-groups-v1'].preservedManualResolutions,true);assert.equal(applyBalancedDateAmountReconciliationPolicy(store),false);
});

test('owner-requested Kalu correction removes only the two later payment records',()=>{
  const payment=(amount,date)=>({id:'PAY-001',amount,date,account:'Prashant Axis 3645',proof:'/proof.jpg'}),store={expenses:{
    'EX-00073':{id:'EX-00073',date:'2026-08-25',nature:'SANKI',amount:100,paidAmount:100,status:'paid',payments:[payment(100,'2026-08-25')]},
    'EX-00077':{id:'EX-00077',date:'2026-08-26',nature:'SANKI',amount:100,paidAmount:100,status:'paid',payments:[payment(100,'2026-08-26')]},
    'EX-OTHER':{id:'EX-OTHER',date:'2026-08-26',nature:'SANKI',amount:100,paidAmount:100,status:'paid',payments:[payment(100,'2026-08-26')]}
  },oneTimeMigrations:{},auditLog:[],auditSeq:0,bankDateOverrides:{'EX-00073/PAY-001':{},'EX-00077/PAY-001':{},'EX-OTHER/PAY-001':{}}};
  assert.equal(applyOwnerRequestedKaluPaymentRemovals(store),true);assert.equal(store.expenses['EX-00073'].payments.length,0);assert.equal(store.expenses['EX-00077'].payments.length,0);assert.equal(store.expenses['EX-OTHER'].payments.length,1);
  assert.equal(store.expenses['EX-00073'].status,'approved');assert.equal(store.expenses['EX-00077'].status,'approved');assert.ok(store.bankDateOverrides['EX-OTHER/PAY-001']);assert.equal(store.auditLog.filter(x=>x.action==='PAYMENT_REMOVED').length,2);
  assert.equal(applyOwnerRequestedKaluPaymentRemovals(store),false);
});

test('vendor ledger UI uses In and Out with status-coloured running balances',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/<th>Date<\/th>'\+entityHead\+'<th>Particulars<\/th><th>Type<\/th><th>Expense \/ transaction reference<\/th><th class="r">In<\/th><th class="r">Out<\/th><th class="r">Balance<\/th>/);
  assert.match(html,/entityHead=showEntity\?'<th>Entity<\/th>'/);
  assert.match(html,/function vendorBalanceHtml\(value\)/);
  assert.match(html,/n<0\?'<span class="pos">/);
  assert.match(html,/<span class="neg"><b>'\+fmt\(n\)\+'<\/b> due<\/span>/);
  assert.match(html,/<span class="muted"><b>'\+fmt\(0\)\+'<\/b> clear<\/span>/);
  assert.match(html,/<b>In<\/b> = payment or advance given to vendor/);
});

test('vendor ledger API returns chronological In and Out rows with a period opening balance',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),original=fs.readFileSync(expenseFile,'utf8'),store=JSON.parse(original),vendor='Ledger Format Test Vendor',key=vendor.toLowerCase();
  try{
    store.vendors=store.vendors||{};store.vendors[key]={name:vendor,notes:''};store.expenses=store.expenses||{};store.vendorAdvances=store.vendorAdvances||[];
    store.expenses['EX-LEDGER-FORMAT-1']={id:'EX-LEDGER-FORMAT-1',date:'2097-01-01',nature:'SANKI',status:'partially_paid',approvedAt:'2097-01-01T10:00:00.000Z',vendor,particulars:'First flower bill',ledger:'FLOWERS',amount:300,paidAmount:100,payments:[{id:'PAY-001',date:'2097-01-02',amount:100,account:'Counter Cash',note:'Part payment'}]};
    store.expenses['EX-LEDGER-FORMAT-2']={id:'EX-LEDGER-FORMAT-2',date:'2097-01-03',nature:'SANKI',status:'approved',approvedAt:'2097-01-03T10:00:00.000Z',vendor,particulars:'Second flower bill',ledger:'FLOWERS',amount:50,paidAmount:0,payments:[]};
    store.vendorAdvances.push({id:'VADV-LEDGER-FORMAT',date:'2097-01-02',nature:'SANKI',vendor,amount:25,remainingAmount:25,bankReference:'BANK-ADVANCE-25',note:'Advance paid'});
    fs.writeFileSync(expenseFile,JSON.stringify(store));
    const full=invoke('GET','/api/expenses/vendors',{role:'owner',query:{nature:'SANKI',from:'2097-01-01',to:'2097-01-03',search:'Ledger Format Test'}}).body.vendors[0];
    assert.equal(full.ledgerOpeningBalance,0);assert.equal(full.ledgerClosingBalance,225);assert.equal(full.ledgerTransactionCount,4);
    assert.deepEqual(full.ledgerRows.map(x=>[x.date,x.type,x.in,x.out,x.balance]),[['2097-01-01','Expense',0,300,300],['2097-01-02','Vendor advance',25,0,275],['2097-01-02','Payment',100,0,175],['2097-01-03','Expense',0,50,225]]);
    assert.equal(full.ledgerRows[0].reference,'EX-LEDGER-FORMAT-1');assert.equal(full.ledgerRows[1].reference,'BANK-ADVANCE-25');assert.equal(full.ledgerRows[2].reference,'EX-LEDGER-FORMAT-1/PAY-001');
    const period=invoke('GET','/api/expenses/vendors',{role:'owner',query:{nature:'SANKI',from:'2097-01-03',to:'2097-01-03',search:'Ledger Format Test'}}).body;
    assert.equal(period.vendors[0].ledgerOpeningBalance,175);assert.equal(period.vendors[0].ledgerRows[0].out,50);assert.equal(period.vendors[0].ledgerClosingBalance,225);assert.equal(period.totalDue,225);assert.equal(period.totalAdvance,0);
  }finally{fs.writeFileSync(expenseFile,original);}
});

test('shared vendor identity combines All while entity filters retain separate balances',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),original=fs.readFileSync(expenseFile,'utf8'),store=JSON.parse(original),vendor='Cross Entity Shared Test';
  try{
    store.vendors=store.vendors||{};store.vendors[vendor.toLowerCase()]={name:vendor,notes:'SANKI membership'};
    store.vendorsByNature=store.vendorsByNature||{};store.vendorsByNature.SAMAST=store.vendorsByNature.SAMAST||{};store.vendorsByNature.SAMAST[vendor.toLowerCase()]={name:vendor,notes:'SAMAST membership'};
    store.expenses=store.expenses||{};
    store.expenses['EX-SHARED-SANKI']={id:'EX-SHARED-SANKI',date:'2097-02-01',nature:'SANKI',status:'partially_paid',approvedAt:'2097-02-01T10:00:00.000Z',vendor,particulars:'SANKI bill',ledger:'FLOWERS',amount:100,paidAmount:40,payments:[{id:'PAY-001',date:'2097-02-02',amount:40,account:'Counter Cash'}]};
    store.expenses['EX-SHARED-SAMAST']={id:'EX-SHARED-SAMAST',date:'2097-02-01',nature:'SAMAST',status:'partially_paid',approvedAt:'2097-02-01T10:00:00.000Z',vendor,particulars:'SAMAST bill',ledger:'General Expenses-A3',amount:300,paidAmount:50,payments:[{id:'PAY-001',date:'2097-02-03',amount:50,account:'Samast Cash'}]};
    fs.writeFileSync(expenseFile,JSON.stringify(store));
    const all=invoke('GET','/api/expenses/vendors',{role:'owner',query:{from:'2097-02-01',to:'2097-02-03',search:'Cross Entity Shared Test'}}).body.vendors;
    assert.equal(all.length,1);assert.deepEqual(all[0].entities,['SAMAST','SANKI']);assert.equal(all[0].ledgerClosingBalance,310);assert.deepEqual(all[0].entityBalances.map(x=>[x.nature,x.ledgerClosingBalance]),[['SAMAST',250],['SANKI',60]]);assert.ok(all[0].ledgerRows.every(x=>['SANKI','SAMAST'].includes(x.nature)));
    const sanki=invoke('GET','/api/expenses/vendors',{role:'owner',query:{nature:'SANKI',from:'2097-02-01',to:'2097-02-03',search:'Cross Entity Shared Test'}}).body.vendors[0];
    const samast=invoke('GET','/api/expenses/vendors',{role:'owner',query:{nature:'SAMAST',from:'2097-02-01',to:'2097-02-03',search:'Cross Entity Shared Test'}}).body.vendors[0];
    assert.equal(sanki.ledgerClosingBalance,60);assert.equal(samast.ledgerClosingBalance,250);
    const reused=invoke('POST','/api/expenses/vendors',{role:'owner',body:{nature:'PERSONAL',name:'cross entity shared test'}});assert.equal(reused.body.name,vendor);assert.equal(reused.body.reusedSharedVendor,true);
    const config=invoke('GET','/api/expenses/config',{role:'owner'}).body;assert.ok(config.vendorsByNature.PERSONAL.includes(vendor));
    const renamed=invoke('POST','/api/expenses/vendors/manage/edit',{role:'owner',body:{nature:'SANKI',name:vendor,newName:'Cross Entity Final Name'}});assert.equal(renamed.status,200);assert.deepEqual(renamed.body.entities,['PERSONAL','SAMAST','SANKI']);
    const afterRename=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(afterRename.expenses['EX-SHARED-SANKI'].vendor,'Cross Entity Final Name');assert.equal(afterRename.expenses['EX-SHARED-SAMAST'].vendor,'Cross Entity Final Name');
    const renamedAll=invoke('GET','/api/expenses/vendors',{role:'owner',query:{from:'2097-02-01',to:'2097-02-03',search:'Cross Entity Final Name'}}).body.vendors;assert.equal(renamedAll.length,1);assert.equal(renamedAll[0].ledgerClosingBalance,310);
  }finally{fs.writeFileSync(expenseFile,original);}
});

test('only the confirmed Geeta spelling pair shares an identity',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),original=fs.readFileSync(expenseFile,'utf8'),store=JSON.parse(original);
  try{
    store.vendors=store.vendors||{};store.vendors['geeta pujan bhandar']={name:'Geeta Pujan Bhandar'};
    store.vendorsByNature=store.vendorsByNature||{};store.vendorsByNature.SAMAST=store.vendorsByNature.SAMAST||{};store.vendorsByNature.SAMAST['geeta poojan bhandar']={name:'Geeta Poojan Bhandar'};
    store.vendors['santosh garbage collector']={name:'Santosh Garbage Collector'};store.vendorsByNature.SAMAST['garbage collector']={name:'Garbage collector'};
    fs.writeFileSync(expenseFile,JSON.stringify(store));
    const geeta=invoke('GET','/api/expenses/vendors',{role:'owner',query:{search:'Geeta'}}).body.vendors;assert.equal(geeta.length,1);assert.equal(geeta[0].name,'Geeta Pujan Bhandar');assert.deepEqual(geeta[0].entities,['SAMAST','SANKI']);
    const garbage=invoke('GET','/api/expenses/vendors',{role:'owner',query:{search:'Garbage'}}).body.vendors;assert.equal(garbage.length,2,'a weaker fuzzy name must remain two vendors until explicitly reviewed');
  }finally{fs.writeFileSync(expenseFile,original);}
});

test('expense reference filter accepts partial numbers and compact rows are numbered', () => {
  const created=invoke('POST','/api/expenses',{body:{vendor:'Reference Search Vendor',amount:57,billPhoto:'/api/expenses/photo/bill.jpg',paymentType:'Cash'}}).body.expense;
  const digits=created.id.replace(/\D/g,'').replace(/^0+/, '');
  const found=invoke('GET','/api/expenses/list',{query:{reference:digits},role:'owner'}).body.expenses;
  assert.ok(found.some(e=>e.id===created.id));
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/Expense \/ bill no\./);
  assert.match(html,/expenseCard\(e,i\+1,\{compactLedger:true\}\)/);
  assert.match(html,/expense-ledger-sub/);
  assert.match(html,/rowNo\?'#'\+rowNo/);
});

test('bill remains mandatory at approval and payment proof is mandatory for cash', async () => {
  const created = invoke('POST', '/api/expenses', { body: {
    ledger: 'FOOD EXPENSE', amount: 250, bill: 'printed', billPhoto: '/api/expenses/photo/bill.jpg',
    vendor: 'Vendor Corrected', paymentType: 'Cash'
  } });
  assert.equal(created.status, 200);
  const id = created.body.expense.id;

  const expenseFile = path.join(tempDir, 'expenses.json');
  const stored = JSON.parse(fs.readFileSync(expenseFile, 'utf8'));
  stored.expenses[id].billPhoto = '';stored.expenses[id].billPhotos=[];
  fs.writeFileSync(expenseFile, JSON.stringify(stored));
  const blockedApproval = invoke('POST', '/api/expenses/:id/approve', { params: { id }, role: 'admin' });
  assert.equal(blockedApproval.status, 400);
  assert.match(blockedApproval.body.error, /Bill photo required/);

  invoke('POST', '/api/expenses/:id', { params: { id }, body: { billPhoto: '/api/expenses/photo/bill.jpg', ledger: 'FOOD EXPENSE' }, role: 'admin' });
  const approved = invoke('POST', '/api/expenses/:id/approve', { params: { id }, role: 'admin' });
  assert.equal(approved.status, 200);

  const blockedPayment = invoke('POST', '/api/expenses/:id/pay', { params: { id }, body: { account: 'Counter Cash' }, role: 'admin' });
  assert.equal(blockedPayment.status, 400);
  assert.match(blockedPayment.body.error, /Payment screenshot required/);

  const paid = invoke('POST', '/api/expenses/:id/pay', { params: { id }, body: { account: 'Counter Cash', paymentProof: '/api/expenses/photo/cash.jpg' }, role: 'admin' });
  assert.equal(paid.status, 200);
  assert.equal(paid.body.expense.status, 'paid');
});

test('one expense preserves multiple vendor bills and multiple payment proofs',()=>{
  const bills=['/api/expenses/photo/bill-a.jpg','/api/expenses/photo/bill-b.jpg'];
  const made=invoke('POST','/api/expenses',{body:{ledger:'FOOD EXPENSE',amount:450,bill:'printed',billPhoto:bills[0],billPhotos:bills,vendor:'Multi Proof Vendor',paymentType:'Cash'},role:'admin'});
  assert.equal(made.status,200);assert.deepEqual(made.body.expense.billPhotos,bills);
  const id=made.body.expense.id;assert.equal(invoke('POST','/api/expenses/:id/approve',{params:{id},role:'admin'}).status,200);
  const proofs=['/api/expenses/photo/pay-a.jpg','/api/expenses/photo/pay-b.jpg'];
  const paid=invoke('POST','/api/expenses/:id/pay',{params:{id},body:{account:'Counter Cash',paymentProof:proofs[0],paymentProofs:proofs},role:'admin'});
  assert.equal(paid.status,200);assert.deepEqual(paid.body.expense.paymentProofs,proofs);assert.deepEqual(paid.body.expense.payments.at(-1).proofs,proofs);
  const dashboard=invoke('GET','/api/expenses/spending-dashboard',{query:{},role:'admin'}).body.payments.find(x=>x.id===id);
  assert.deepEqual(dashboard.billPhotos,bills);assert.deepEqual(dashboard.proofs,proofs);
});

test('claimant identity is automatic and claimant-only fields are enforced server-side', () => {
  const created = invoke('POST', '/api/expenses', { body: {
    ledger: 'FOOD EXPENSE', amount: 175, bill: 'printed', billPhoto: '/api/expenses/photo/bill.jpg',
    vendor: 'Vendor Corrected', type: 'fixed',
    claimant: 'spoofed-name', account: 'Private account', channel: 'POS', paymentType: 'UPI',
    qrPhoto: '/api/expenses/photo/vendor-qr.jpg'
  } });
  assert.equal(created.status, 200);
  assert.equal(created.body.expense.claimant, 'arshpreet');
  assert.equal(created.body.expense.account, '');
  assert.equal(created.body.expense.channel, 'Shared');
  assert.equal(created.body.expense.paymentType, 'UPI');
  assert.equal(created.body.expense.qrPhoto, '/api/expenses/photo/vendor-qr.jpg');
  assert.equal(created.body.expense.type, 'variable');
  assert.equal(created.body.expense.ledger, '');

  const edited = invoke('POST', '/api/expenses/:id', { params: { id: created.body.expense.id }, body: {
    claimant: 'another-spoof', channel: 'POS'
  }, role: 'claimant' });
  assert.equal(edited.status, 403, 'claimants cannot mutate their submitted expense');
  const unchanged=invoke('GET','/api/expenses/:id',{params:{id:created.body.expense.id}}).body.expense;
  assert.equal(unchanged.claimant, 'arshpreet');
  assert.equal(unchanged.channel, 'Shared');

  const approverEdit = invoke('POST', '/api/expenses/:id', { params: { id: created.body.expense.id }, body: { channel: 'POS' }, role: 'accounting' });
  assert.equal(approverEdit.body.expense.channel, 'POS');
});

test('UPI requires a vendor QR photo while Cash and Credit do not', () => {
  const upiWithoutQr = invoke('POST', '/api/expenses', { body: {
    ledger: 'FOOD EXPENSE', vendor: 'Vendor Corrected', amount: 100, bill: 'printed', billPhoto: '/api/expenses/photo/bill.jpg', paymentType: 'UPI'
  } });
  assert.equal(upiWithoutQr.status, 400);
  assert.match(upiWithoutQr.body.error, /QR-code photo is required/);

  for (const paymentType of ['Cash', 'Credit']) {
    const result = invoke('POST', '/api/expenses', { body: {
      ledger: 'FOOD EXPENSE', vendor: 'Vendor Corrected', amount: 100, bill: 'printed', billPhoto: '/api/expenses/photo/bill.jpg', paymentType
    } });
    assert.equal(result.status, 200);
    assert.equal(result.body.expense.paymentType, paymentType);
    assert.equal(result.body.expense.qrPhoto, '');
  }
});

test('SAMAST expenses are separate and only its accounting role can approve them', () => {
  const sankiPlBefore = summaryForPL();
  const created = invoke('POST', '/api/expenses', { body: {
    nature: 'SAMAST', vendor: 'Kirti Nagar Service', amount: 700,
    billPhoto: '/api/expenses/photo/samast-bill.jpg', paymentType: 'Cash'
  } });
  assert.equal(created.status, 200);
  assert.equal(created.body.expense.nature, 'SAMAST');
  invoke('POST', '/api/expenses/:id', { params: { id: created.body.expense.id }, body: { ledger: 'Operating Expense' }, role: 'owner' });

  const wrongBooks = invoke('POST', '/api/expenses/:id/approve', { params: { id: created.body.expense.id }, role: 'accounting' });
  assert.equal(wrongBooks.status, 403);
  const samastApproval = invoke('POST', '/api/expenses/:id/approve', { params: { id: created.body.expense.id }, role: 'samast_accounting' });
  assert.equal(samastApproval.status, 200);
  const adminConfig = invoke('GET', '/api/expenses/config', { role: 'admin' });
  assert.deepEqual(adminConfig.body.payingAccountsByNature.SAMAST, ['Prashant Axis 3645','IndusInd Bank 8181','Counter Cash','Gagan Sir Cash','Prashant Cash','Services','IndusInd Bank 7883','ICICI Bank 0993','Kirti Nagar Cash']);
  const paid = invoke('POST', '/api/expenses/:id/pay', { params: { id: created.body.expense.id }, role: 'admin', body: { account:'Gagan Sir Cash',paymentProof:'/api/expenses/photo/samast-payment.jpg' } });
  assert.equal(paid.status, 200, JSON.stringify(paid.body));
  assert.equal(paid.body.expense.payments.at(-1).account, 'Gagan Sir Cash');
  assert.deepEqual(summaryForPL(), sankiPlBefore, 'SAMAST must never enter the SANKI Results');

  const samastList = invoke('GET', '/api/expenses/list', { query: {}, role: 'samast_accounting' });
  assert.ok(samastList.body.expenses.length > 0);
  assert.ok(samastList.body.expenses.every(e => e.nature === 'SAMAST'));
  const sankiList = invoke('GET', '/api/expenses/list', { query: {}, role: 'accounting' });
  assert.ok(sankiList.body.expenses.every(e => (e.nature || 'SANKI') !== 'SAMAST'));
});

test('PERSONAL stays outside business Results and each claimant sees only their own records', () => {
  const sankiPlBefore = summaryForPL();
  const personalConfig = invoke('GET', '/api/expenses/config', { role: 'personal_claimant' });
  assert.deepEqual(personalConfig.body.natures, ['PERSONAL']);
  const adminConfig = invoke('GET', '/api/expenses/config', { role: 'admin' });
  assert.ok(!adminConfig.body.natures.includes('PERSONAL'));
  assert.ok(!adminConfig.body.approvalNatures.includes('PERSONAL'));
  const claimantConfig = invoke('GET', '/api/expenses/config', { role: 'claimant' });
  assert.ok(claimantConfig.body.natures.includes('PERSONAL'), 'Pradeep, Shivam and Arshpreet claimant accounts can log PERSONAL expenses');

  const created = invoke('POST', '/api/expenses', { role: 'personal_claimant', body: {
    nature: 'PERSONAL', vendor: 'Private Vendor', amount: 900,
    billPhoto: '/api/expenses/photo/personal-bill.jpg', paymentType: 'Cash'
  } });
  assert.equal(created.status, 200);
  assert.equal(created.body.expense.nature, 'PERSONAL');

  const creatorList = invoke('GET', '/api/expenses/list', { query: { nature: 'PERSONAL' }, role: 'personal_claimant' });
  assert.equal(creatorList.status, 200);
  assert.deepEqual(creatorList.body.expenses.map(e => e.id), [created.body.expense.id]);

  const otherClaimantList = invoke('GET', '/api/expenses/list', { query: { nature: 'PERSONAL' }, role: 'claimant' });
  assert.equal(otherClaimantList.status, 200);
  assert.ok(!otherClaimantList.body.expenses.some(e => e.id === created.body.expense.id), 'another claimant must not see the PERSONAL record');

  const adminList = invoke('GET', '/api/expenses/list', { query: { nature: 'PERSONAL' }, role: 'admin' });
  assert.equal(adminList.status, 403);
  const adminApproval = invoke('POST', '/api/expenses/:id/approve', { params: { id: created.body.expense.id }, role: 'admin' });
  assert.equal(adminApproval.status, 403, 'Admin must not access PERSONAL approval data');

  invoke('POST', '/api/expenses/:id', { params: { id: created.body.expense.id }, body: { ledger: 'General Expense' }, role: 'owner' });
  const ownerApproval = invoke('POST', '/api/expenses/:id/approve', { params: { id: created.body.expense.id }, role: 'owner' });
  assert.equal(ownerApproval.status, 200);
  assert.deepEqual(summaryForPL(), sankiPlBefore, 'PERSONAL must never enter a business Results');
});

test('audit log groups each expense into a readable complete lifecycle with user, device and IP', () => {
  const created=invoke('POST','/api/expenses',{role:'claimant',body:{nature:'SANKI',vendor:'Audit Timeline Vendor',particulars:'Audit test',amount:125.5,billPhoto:'/api/expenses/photo/audit.jpg',paymentType:'Cash'}}).body.expense;
  invoke('POST','/api/expenses/:id',{role:'admin',params:{id:created.id},body:{ledger:'General Expense'}});
  invoke('POST','/api/expenses/:id/approve',{role:'admin',params:{id:created.id}});
  invoke('POST','/api/expenses/:id/pay',{role:'admin',params:{id:created.id},body:{amount:125.5,account:'Counter Cash',paymentType:'Cash',paymentProof:'/api/expenses/photo/audit-payment.jpg'}});
  const result=invoke('GET','/api/expenses/audit-log',{role:'owner',query:{subject:created.id}});
  assert.equal(result.status,200);const record=result.body.records.find(x=>x.id===created.id);assert.ok(record);
  assert.deepEqual(record.timeline.map(x=>x.action),['CREATED','EDITED','APPROVED','PAYMENT_RECORDED']);
  assert.equal(record.timeline[0].user,'arshpreet');assert.equal(record.timeline[0].device,'Mobile');assert.equal(record.timeline[0].ip,'203.0.113.10');
  assert.equal(record.amount,125.5);assert.equal(record.status,'paid');
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8'));
  stored.auditLog=stored.auditLog.filter(x=>!(x.subjectId===created.id&&x.action==='CREATED'));fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const reconstructed=invoke('GET','/api/expenses/audit-log',{role:'owner',query:{subject:created.id}}).body.records.find(x=>x.id===created.id);
  assert.equal(reconstructed.timeline[0].action,'CREATED');assert.match(reconstructed.timeline[0].note,/reconstructed/i);assert.equal(reconstructed.timeline[0].user,'arshpreet');
});

test('all expenses and spending dashboard support broad closest-match search', () => {
  const exact=historicalClaim({body:{date:'2026-09-13',ledger:'FOOD EXPENSE',vendor:'Needle',particulars:'Tailoring supplies',amount:101,billPhoto:'/api/expenses/photo/needle.jpg',paymentType:'Cash'}}).body.expense;
  const partial=historicalClaim({body:{date:'2026-09-13',ledger:'FOOD EXPENSE',vendor:'Tailor Shop',particulars:'Needle repair service',amount:102,billPhoto:'/api/expenses/photo/repair.jpg',paymentType:'Cash'}}).body.expense;
  const list=invoke('GET','/api/expenses/list',{query:{search:'Needle'},role:'owner'}).body.expenses;
  assert.equal(list[0].id,exact.id,'an exact vendor match ranks before a particulars match');
  assert.ok(list.some(expense=>expense.id===partial.id));
  assert.equal(invoke('GET','/api/expenses/list',{query:{search:'repair servce'},role:'owner'}).body.expenses[0].id,partial.id,'minor missing letters still find the closest entry');
  assert.equal(invoke('POST','/api/expenses/:id',{params:{id:exact.id},role:'owner',body:{ledger:'FOOD EXPENSE',vendor:'Needle'}}).status,200);
  assert.equal(invoke('POST','/api/expenses/:id/approve',{params:{id:exact.id},role:'owner'}).status,200);
  assert.equal(invoke('POST','/api/expenses/:id/pay',{params:{id:exact.id},role:'owner',body:{amount:101,account:'Counter Cash',paymentType:'Cash',paymentProof:'/api/expenses/photo/needle-payment.jpg'}}).status,200);
  const dashboard=invoke('GET','/api/expenses/spending-dashboard',{query:{search:'Needle'},role:'owner'}).body;
  assert.ok(dashboard.payments.some(payment=>payment.id===exact.id));
  assert.ok(dashboard.count>=1);
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/id="lf_search"/);assert.match(html,/id="sd_search"/);
  assert.match(html,/search='\+encodeURIComponent\(focused\?'':el\('lf_search'\)\.value\)/);
  assert.match(html,/spending-dashboard\?from=.*&search=/);
});

test('spending dashboard still loads when posted salary advances add paying accounts', () => {
  const salaryFile = path.join(tempDir, 'salary.json');
  const previous = fs.existsSync(salaryFile) ? fs.readFileSync(salaryFile) : null;
  try {
    fs.writeFileSync(salaryFile, JSON.stringify({
      advances: {
        'ADV-DASHBOARD': {
          id: 'ADV-DASHBOARD',
          empId: 'EMP-1',
          employeeName: 'Test Employee',
          date: '2026-09-23',
          amount: 500,
          account: 'IndusInd Bank 8181',
          payingNature: 'SANKI',
          active: true
        }
      }
    }));
    const result = invoke('GET', '/api/expenses/spending-dashboard', { role: 'owner', query: {} });
    assert.equal(result.status, 200);
    assert.ok(result.body.accounts.includes('IndusInd Bank 8181'));
  } finally {
    if (previous) fs.writeFileSync(salaryFile, previous);
    else fs.rmSync(salaryFile, { force: true });
  }
});

test('claimant-funded salary advance appears as reimbursement due and clears against claimant ledger',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),salaryFile=path.join(tempDir,'salary.json');if(!fs.existsSync(expenseFile))fs.writeFileSync(expenseFile,'{}');const expenseBefore=fs.readFileSync(expenseFile),salaryBefore=fs.existsSync(salaryFile)?fs.readFileSync(salaryFile):null;
  try{
    fs.writeFileSync(salaryFile,JSON.stringify({advances:{'ADV-SHIVAM-500':{id:'ADV-SHIVAM-500',employeeName:'Shivam',date:'2026-09-30',amount:500,account:'Arshpreet 1919',payingNature:'SANKI',proof:'/api/expenses/photo/shivam-advance.jpg',proofs:['/api/expenses/photo/shivam-advance.jpg'],active:true,createdBy:'owner-user',createdAt:'2026-09-30T10:00:00.000Z'}}}));
    const pending=invoke('GET','/api/expenses/reimbursements',{role:'owner',query:{nature:'SANKI'}});
    const claim=pending.body.reimbursements.find(x=>x.salaryAdvanceId==='ADV-SHIVAM-500');
    assert.ok(claim);assert.equal(claim.claimant,'arshpreet');assert.equal(claim.closingBalance,500);assert.equal(claim.vendor,'Shivam');
    const paid=invoke('POST','/api/expenses/:id/reimburse',{role:'owner',params:{id:claim.id},body:{account:'Axis Bank 3448',amount:500,date:'2026-09-30',paymentProof:'/api/expenses/photo/arshpreet-reimbursement.jpg'}});
    assert.equal(paid.status,200);assert.equal(paid.body.expense.reimbursementStatus,'reimbursed');
    const claimantLedger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Arshpreet 1919'}}).body;
    assert.equal(claimantLedger.entries.filter(x=>x.id===claim.id+'/REIM-001/RECEIVED'&&x.credit===500).length,1);
    const companyLedger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448'}}).body;
    assert.equal(companyLedger.entries.filter(x=>x.id===claim.id+'/REIM-001'&&x.debit===500).length,1);
  }finally{
    fs.writeFileSync(expenseFile,expenseBefore);if(salaryBefore)fs.writeFileSync(salaryFile,salaryBefore);else fs.rmSync(salaryFile,{force:true});
  }
});

test('All Expenses ignores stale responses after the date range changes', () => {
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/listRequestSeq=0/);
  assert.match(html,/var requestSeq=\+\+listRequestSeq/);
  assert.match(html,/if\(requestSeq!==listRequestSeq\)return/);
});

test('an audited payment correction removes only the selected payment and reopens the expense',()=>{
  const created=invoke('POST','/api/expenses',{role:'admin',body:{nature:'SANKI',vendor:'Payment Correction Vendor',particulars:'Keep the expense',ledger:'General Expense',amount:200,billPhoto:'/api/expenses/photo/correction-bill.jpg',paymentType:'Cash'}}).body.expense;
  invoke('POST','/api/expenses/:id/approve',{role:'admin',params:{id:created.id}});
  invoke('POST','/api/expenses/:id/pay',{role:'admin',params:{id:created.id},body:{amount:200,account:'Counter Cash',paymentType:'Cash',paymentProof:'/api/expenses/photo/wrong-payment.jpg'}});
  const refused=invoke('DELETE','/api/expenses/:id/payments/:paymentId',{role:'admin',params:{id:created.id,paymentId:'PAY-001'},body:{}});
  assert.equal(refused.status,400);
  const removed=invoke('DELETE','/api/expenses/:id/payments/:paymentId',{role:'admin',params:{id:created.id,paymentId:'PAY-001'},body:{reason:'Payment needs to be modified'}});
  assert.equal(removed.status,200);assert.equal(removed.body.removedPayment.amount,200);assert.equal(removed.body.expense.id,created.id);assert.equal(removed.body.expense.payments.length,0);assert.equal(removed.body.expense.paidAmount,0);assert.equal(removed.body.expense.status,'approved');assert.equal(removed.body.expense.paymentProof,'');
  const auditResult=invoke('GET','/api/expenses/audit-log',{role:'owner',query:{subject:created.id,action:'PAYMENT_REMOVED'}});
  const event=auditResult.body.records.find(x=>x.id===created.id).timeline.find(x=>x.action==='PAYMENT_REMOVED');
  assert.equal(event.paymentId,'PAY-001');assert.equal(event.before.amount,200);assert.deepEqual(event.after,{paidAmount:0,status:'approved'});assert.equal(event.note,'Payment needs to be modified');
  assert.equal(invoke('DELETE','/api/expenses/:id/payments/:paymentId',{role:'admin',params:{id:created.id,paymentId:'PAY-001'},body:{reason:'Duplicate request'}}).status,404);
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/>Unpay</);assert.match(html,/window\.unpayExpense/);assert.match(html,/An unpay reason is required for the audit trail/);
});

test('deleted expenses remain visible in audit logs with snapshot, actor and required reason', () => {
  const created=invoke('POST','/api/expenses',{role:'claimant',body:{nature:'SANKI',vendor:'Deleted Audit Vendor',particulars:'Incorrect duplicate expense',amount:777,billPhoto:'/api/expenses/photo/deleted-audit.jpg',paymentType:'Cash'}}).body.expense;
  const refused=invoke('DELETE','/api/expenses/:id',{role:'admin',params:{id:created.id},body:{}});
  assert.equal(refused.status,400);
  const removed=invoke('DELETE','/api/expenses/:id',{role:'admin',params:{id:created.id},body:{reason:'Duplicate entered by mistake'}});
  assert.equal(removed.status,200);
  const result=invoke('GET','/api/expenses/audit-log',{role:'owner',query:{subject:created.id,action:'DELETED'}});
  const record=result.body.records.find(x=>x.id===created.id);
  assert.ok(record);
  assert.equal(record.status,'deleted');
  assert.equal(record.vendor,'Deleted Audit Vendor');
  const deleted=record.timeline.find(x=>x.action==='DELETED');
  assert.equal(deleted.note,'Duplicate entered by mistake');
  assert.equal(deleted.before.amount,777);
  assert.ok(deleted.user);
});

test('claimant form supports searchable direct vendor entry and phone gallery uploads', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  assert.match(html, /id="f_vendor"/);
  assert.match(html, /id="vendorSuggestions" class="combo-menu"/);
  assert.match(html, /No existing match/);
  assert.match(html, /id="f_totalamount"/);
  assert.doesNotMatch(html, /id="reqLedBtn"/);
  assert.doesNotMatch(html, /function requestLedger/);
  assert.match(html, /Have you already paid for this expense/);
  assert.match(html, /id="f_personalproof"/);
  assert.match(html, /id="f_installment"/);
  assert.match(html, /id="f_paymenttype"/);
  assert.match(html, /id="f_qrphoto"/);
  assert.match(html, /id="f_billcamera"[^>]*capture="environment"/);
  assert.match(html, /id="f_billfile"[^>]*accept="image\/\*"/);
  assert.doesNotMatch(html, /id="f_runner"/);
  assert.doesNotMatch(html, /id="f_funded"/);
  assert.doesNotMatch(html, /id="f_account"/);
  assert.match(html, /id="f_nature"/);
  assert.match(html, /SAMAST \(Kirti Nagar\)/);
});

test('Admin or Owner can assign a category directly in the pending expense list', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  assert.match(html, /placeholder="Search or create category…"/);
  assert.match(html, /window\.assignCategory\s*=\s*function/);
  assert.match(html, /New category created and assigned/);
});

test('every pending expense opens a vendor and category review dialog before approval', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  assert.match(html, /id="approveDlg"/);
  assert.match(html, /if\(e\.status==='pending'\)/);
  assert.match(html, /Confirm and approve/);
  assert.match(html, /id="approveVendor"[^>]*role="combobox"/);
  assert.match(html, /bindVendorPicker\('approveVendor'\)/);
  assert.match(html, /approveCategory/);
  assert.match(html, /return api\('\/api\/expenses\/'\+id\+'\/approve'/);
  assert.match(html, /list="approvalLedgerList"/);
  assert.match(html, /Category changes follow the existing Admin \/ Owner permissions/);
  assert.match(html, /New category created and assigned/);
});

test('approvers can select existing vendors while logging and correct them through audited pending review',()=>{
  const target='Vendor picker SANKI target',samast='Vendor picker SAMAST target';
  assert.equal(invoke('POST','/api/expenses/vendors',{role:'owner',body:{nature:'SANKI',name:target}}).status,200);
  assert.equal(invoke('POST','/api/expenses/vendors',{role:'owner',body:{nature:'SAMAST',name:samast}}).status,200);
  for(const role of ['claimant','accounting','samast_accounting','admin','owner']){
    const cfg=invoke('GET','/api/expenses/config',{role}).body;
    assert.ok(cfg.vendorsByNature.SANKI.includes(target));assert.ok(cfg.vendorsByNature.SAMAST.includes(samast));
    if(role!=='owner')assert.deepEqual(cfg.vendorsByNature.PERSONAL,[]);
  }
  for(const [role,nature,vendor] of [['accounting','SANKI',target],['samast_accounting','SAMAST',samast]]){
    const logged=invoke('POST','/api/expenses',{role,body:{nature,vendor,particulars:'Vendor picker test',amount:100,paymentType:'Cash',billPhoto:'/api/expenses/photo/vendor-picker-bill.jpg'}});
    assert.equal(logged.status,200,JSON.stringify(logged.body));assert.equal(logged.body.expense.vendor,vendor);
    const id=logged.body.expense.id,category=invoke('GET','/api/expenses/config',{role:'owner'}).body.ledgersByNature[nature][0];
    assert.equal(invoke('POST','/api/expenses/:id',{role:'admin',params:{id},body:{ledger:category.name,type:category.type}}).status,200);
    const typo=invoke('POST','/api/expenses/:id',{role,params:{id},body:{vendor:'Vendor picker typo'}});assert.equal(typo.status,200);
    const corrected=invoke('POST','/api/expenses/:id',{role,params:{id},body:{vendor}});assert.equal(corrected.status,200,JSON.stringify(corrected.body));
    assert.equal(corrected.body.expense.ledger,category.name);assert.ok(corrected.body.expense.auditHistory.at(-1).changes.some(c=>c.field==='vendor'&&c.after===vendor));
    assert.equal(invoke('POST','/api/expenses/:id/approve',{role:role==='accounting'?'samast_accounting':'accounting',params:{id}}).status,403);
    const approved=invoke('POST','/api/expenses/:id/approve',{role,params:{id},body:{expectedStatus:'pending'}});assert.equal(approved.status,200,JSON.stringify(approved.body));assert.equal(approved.body.expense.vendor,vendor);
    const beforeRetry=fs.readFileSync(path.join(tempDir,'expenses.json'),'utf8');
    const retry=invoke('POST','/api/expenses/:id/approve',{role,params:{id},body:{expectedStatus:'pending'}});assert.equal(retry.status,409);assert.match(retry.body.error,/no longer pending/);
    assert.equal(fs.readFileSync(path.join(tempDir,'expenses.json'),'utf8'),beforeRetry,'retry cannot undo approval or alter the audit history');
    assert.equal(invoke('POST','/api/expenses/:id/approve',{role:'claimant',params:{id}}).status,403);
  }
});

test('payment dialog lists stored accounts and lets Admin or Owner add one', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  const server = fs.readFileSync(path.join(__dirname, '..', 'modules', 'expenses.js'), 'utf8');
  assert.match(html, /id="payAddAcct"/);
  assert.match(html, /api\('\/api\/expenses\/accounts'/);
  assert.match(server, /function storedAccountNames\(s\)/);
  assert.match(server, /router\.post\('\/api\/expenses\/accounts'/);
  assert.match(server, /Select the account used for this payment/);
});

test('claimant list defaults to all own entities and exposes payment proof', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  assert.match(html, /<option value="">All<\/option>/);
  assert.match(html, /paymentProofs=e\.paymentProofs/);
  assert.match(html, /proofGallery\(paymentProofs,'Payment'\)/);
});

test('expense deep links load only the selected record and normal lists are bounded', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  const server = fs.readFileSync(path.join(__dirname, '..', 'modules', 'expenses.js'), 'utf8');
  assert.match(html, /focusedExpenseId/);
  assert.match(html, /&limit=75/);
  assert.match(html, /&id='\+encodeURIComponent\(focused\)/);
  assert.match(html, /card\.open=true/);
  assert.match(server, /if \(id && e\.id !== id\) return false/);
  assert.match(server, /hasMore: totalCount > list\.length/);
});

test('expense history uses an ivory and emerald table row with inline expandable evidence', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  assert.match(html, /function expenseCard\(e,rowNo,options\)/);
  assert.match(html, /expense-ledger-shell/);
  assert.match(html, /expense-ledger-head/);
  assert.match(html, /Vendor \/ particulars/);
  assert.match(html, />Group</);
  assert.match(html, />Category</);
  assert.match(html, /expense-ledger-card/);
  assert.match(html, /function expenseLedgerSummary/);
  assert.match(html, /class="claim-detail"/);
  assert.match(html, /d\.expenses\.map\(function\(e,i\)\{return expenseCard\(e,i\+1,\{compactLedger:true\}\);\}\)/);
  assert.match(html, /Group: '\+esc\(e\.categoryGroup\|\|'Ungrouped'\)/);
  assert.match(html, /Payment history/);
});

test('approvers get a pending payments workspace with balances and partial-payment history', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  const server = fs.readFileSync(path.join(__dirname, '..', 'modules', 'expenses.js'), 'utf8');
  assert.match(html, /data-t="pending"/);
  assert.match(html, /function renderPendingPayments\(\)/);
  assert.match(html, /Record payment/);
  assert.match(server, /router\.get\('\/api\/expenses\/pending-payments'/);
  assert.match(server, /\['approved', 'partially_paid'\]\.includes\(e\.status\)/);
  assert.match(server, /canApproveExpenseNature\(req, e\)/);
});

test('account transfers create equal debit and credit ledger entries', () => {
  const before = invoke('GET', '/api/expenses/balances', { query: { nature: 'SANKI' }, role: 'owner' }).body.accounts;
  const cashBefore = before.find(a => a.name === 'Counter Cash').balance;
  const paytmBefore = before.find(a => a.name === 'Tiana 0425').balance;
  const transfer = invoke('POST', '/api/expenses/transfers', { role: 'owner', body: {
    nature: 'SANKI', fromAccount: 'Counter Cash', toAccount: 'Tiana 0425', amount: 250,
    date: '2026-08-22', proof: '/api/expenses/photo/transfer.jpg', note: 'Test transfer'
  } });
  assert.equal(transfer.status, 200);
  const after = invoke('GET', '/api/expenses/balances', { query: { nature: 'SANKI' }, role: 'owner' }).body.accounts;
  assert.equal(after.find(a => a.name === 'Counter Cash').balance, cashBefore - 250);
  assert.equal(after.find(a => a.name === 'Tiana 0425').balance, paytmBefore + 250);
  const laterPeriod=invoke('GET','/api/expenses/balances',{query:{nature:'SANKI',from:'2026-08-23',to:'2026-08-31'},role:'owner'}).body.accounts.find(a=>a.name==='Tiana 0425');
  assert.equal(laterPeriod.transferredIn,0);
  assert.equal(laterPeriod.balance,paytmBefore+250); // closing balance retains earlier money
  const cashLedger = invoke('GET', '/api/expenses/account-ledger', { query: { nature: 'SANKI', account: 'Counter Cash' }, role: 'owner' }).body;
  const paytmLedger = invoke('GET', '/api/expenses/account-ledger', { query: { nature: 'SANKI', account: 'Tiana 0425' }, role: 'owner' }).body;
  assert.equal(cashLedger.entries.find(x => x.id === transfer.body.transfer.id).debit, 250);
  assert.equal(paytmLedger.entries.find(x => x.id === transfer.body.transfer.id).credit, 250);
  const personalBlocked = invoke('GET', '/api/expenses/account-ledger', { query: { nature: 'PERSONAL', account: 'Counter Cash' }, role: 'admin' });
  assert.equal(personalBlocked.status, 403);
});

test('manual transfer routes reject a blank reason without changing the ledgers',()=>{
  const storePath=path.join(path.dirname(process.env.DATA_PATH),'expenses.json');
  const before=fs.readFileSync(storePath,'utf8');
  const result=invoke('POST','/api/expenses/transfers',{role:'owner',body:{
    nature:'SANKI',fromAccount:'Counter Cash',toAccount:'Tiana 0425',amount:250,
    date:'2026-08-22',proof:'/api/expenses/photo/transfer-reason.jpg',note:'   '
  }});
  assert.equal(result.status,400);assert.match(result.body.error,/why this transfer/i);
  assert.equal(fs.readFileSync(storePath,'utf8'),before);
  assert.equal(telegramRecordTransfer('gaganlambasanki',{fromAccount:'3448',toAccount:'1919',amount:500,date:'2026-08-26',proof:'/api/expenses/photo/no-reason.jpg'}).success,false);
  assert.equal(telegramRecordNamitaTransfer('gaganlambasanki',{fromAccount:'7883',toAccount:'5464',amount:500,date:'2026-08-26',proof:'/api/expenses/photo/no-namita-reason.jpg'}).success,false);
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/Reason for transfer — required/);assert.match(html,/if\(x\.kind==='transfer'&&!note\.trim\(\)\)/);
  const telegram=fs.readFileSync(path.join(__dirname,'..','modules','telegram.js'),'utf8');
  assert.doesNotMatch(telegram,/raw\|\|'Personal transfer'/);assert.match(telegram,/reason for the transfer as its caption/);
});

test('a historical transfer already included in an opening balance remains auditable without being counted twice',()=>{
  const before=invoke('GET','/api/expenses/balances',{query:{nature:'SANKI'},role:'owner'}).body.accounts.find(a=>a.name==='Axis Bank 3448').balance;
  const made=invoke('POST','/api/expenses/transfers',{role:'owner',body:{nature:'SANKI',fromAccount:'Counter Cash',toAccount:'Axis Bank 3448',amount:21000,date:'2026-08-12',proof:'/api/expenses/photo/opening-absorbed.jpg',note:'Included in opening balance'}});
  const storePath=path.join(tempDir,'expenses.json'),store=JSON.parse(fs.readFileSync(storePath,'utf8')),transfer=store.transfers.find(x=>x.id===made.body.transfer.id);
  transfer.creditAbsorbedIntoOpeningAccounts=['Axis Bank 3448'];transfer.openingBalanceTreatmentNote='Already represented by the opening balance';fs.writeFileSync(storePath,JSON.stringify(store));
  const after=invoke('GET','/api/expenses/balances',{query:{nature:'SANKI'},role:'owner'}).body.accounts.find(a=>a.name==='Axis Bank 3448').balance;
  assert.equal(after,before,'the historical destination credit is not added again');
  const row=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Axis Bank 3448'},role:'owner'}).body.entries.find(x=>x.id===made.body.transfer.id);
  assert.equal(row.kind,'opening_absorbed_transfer');assert.equal(row.credit,0);assert.equal(row.actualCredit,21000);assert.match(row.description,/already included in opening balance/i);
});

test('only Owner can delete a transfer and both ledger sides disappear with an audit trail', () => {
  const made=invoke('POST','/api/expenses/transfers',{role:'owner',body:{nature:'SANKI',fromAccount:'Counter Cash',toAccount:'Tiana 0425',amount:321,date:'2026-08-25',proof:'/api/expenses/photo/delete-transfer.jpg',note:'Temporary transfer'}});
  const id=made.body.transfer.id;
  const denied=invoke('POST','/api/expenses/transfers/:id/delete',{role:'admin',params:{id},body:{reason:'Wrong entry'}});assert.equal(denied.status,403);
  const missingReason=invoke('POST','/api/expenses/transfers/:id/delete',{role:'owner',params:{id},body:{}});assert.equal(missingReason.status,400);
  const removed=invoke('POST','/api/expenses/transfers/:id/delete',{role:'owner',params:{id},body:{reason:'Entered by mistake'}});assert.equal(removed.status,200);
  const cash=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Counter Cash'}}).body;
  const tiana=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Tiana 0425'}}).body;
  assert.ok(!cash.entries.some(x=>x.id===id));assert.ok(!tiana.entries.some(x=>x.id===id));
  const auditRows=invoke('GET','/api/expenses/audit-log',{role:'owner'}).body.entries||invoke('GET','/api/expenses/audit-log',{role:'owner'}).body.auditLog||[];
  assert.ok(auditRows.some(x=>x.subjectId===id&&x.action==='TRANSFER_DELETED'));
});

test('claimant accounts are valid transfer endpoints in the app and Telegram', () => {
  const config=invoke('GET','/api/expenses/config',{role:'owner'}).body;
  assert.ok(config.transferAccountsByNature.SANKI.includes('Arshpreet 1919'));
  assert.ok(config.transferAccountsByNature.SAMAST.includes('Arshpreet 1919'));
  assert.ok(!config.accountsByNature.SANKI.includes('Arshpreet 1919'));
  const appTransfer=invoke('POST','/api/expenses/transfers',{role:'owner',body:{fromNature:'SANKI',fromAccount:'Axis Bank 3448',toNature:'SANKI',toAccount:'Arshpreet 1919',amount:1000,date:'2026-08-26',note:'Funds transferred to claimant account',proof:'/api/expenses/photo/claimant-transfer.jpg'}});
  assert.equal(appTransfer.status,200);
  assert.equal(appTransfer.body.transfer.toAccount,'Arshpreet 1919');
  const telegramTransfer=telegramRecordTransfer('gaganlambasanki',{fromAccount:'3448',toAccount:'1919',amount:500,date:'2026-08-26',note:'Claimant account funding',proof:'/api/expenses/photo/claimant-transfer-tg.jpg'});
  assert.equal(telegramTransfer.success,true);
  assert.equal(telegramTransfer.transfer.fromNature,'SANKI');
  assert.equal(telegramTransfer.transfer.toNature,'SANKI');
  assert.equal(telegramTransfer.transfer.toAccount,'Arshpreet 1919');
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/transferAccountsByNature/);
});

test('asset-sale receipt and cross-entity withdrawal create a complete money trail', () => {
  const receipt=invoke('POST','/api/expenses/receipts',{role:'owner',body:{nature:'SAMAST',account:'Kirti Nagar Cash',receiptType:'asset_sale',source:'Buyer of basement iron racks',amount:27500,date:'2026-08-22',note:'Iron racks sold',proof:'/api/expenses/photo/rack-sale.jpg'}});
  assert.equal(receipt.status,200);
  const transfer=invoke('POST','/api/expenses/transfers',{role:'owner',body:{fromNature:'SAMAST',fromAccount:'Kirti Nagar Cash',toNature:'PERSONAL',toAccount:'Gagan Personal Cash',classification:'owner_withdrawal',amount:27500,date:'2026-08-22',note:'Cash used for personal nanny payment',proof:'/api/expenses/photo/cash-transfer.jpg'}});
  assert.equal(transfer.status,200);
  const samast=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SAMAST',account:'Kirti Nagar Cash'}}).body;
  const personal=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'PERSONAL',account:'Gagan Personal Cash'}}).body;
  assert.equal(samast.entries.find(x=>x.id===receipt.body.receipt.id).credit,27500);
  assert.equal(samast.entries.find(x=>x.id===transfer.body.transfer.id).debit,27500);
  assert.equal(personal.entries.find(x=>x.id===transfer.body.transfer.id).credit,27500);
  assert.match(personal.entries.find(x=>x.id===transfer.body.transfer.id).description,/owner withdrawal/);
  const samastBalance=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SAMAST'}}).body.accounts.find(x=>x.name==='Kirti Nagar Cash');
  const personalBalance=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'PERSONAL'}}).body.accounts.find(x=>x.name==='Gagan Personal Cash');
  assert.equal(samastBalance.balance,0);
  assert.equal(personalBalance.balance,27500);
});

test('Owner may declare a cash receipt without proof only with a reason', () => {
  const missingReason=invoke('POST','/api/expenses/receipts',{role:'owner',body:{nature:'SAMAST',account:'Kirti Nagar Cash',receiptType:'asset_sale',source:'Iron racks buyer',amount:27500}});assert.equal(missingReason.status,400);
  const declared=invoke('POST','/api/expenses/receipts',{role:'owner',body:{nature:'SAMAST',account:'Kirti Nagar Cash',receiptType:'asset_sale',source:'Iron racks buyer',amount:27500,note:'Cash received; no external proof was available.'}});assert.equal(declared.status,200);assert.match(declared.body.receipt.proofException,/Owner cash declaration/);
  const adminDenied=invoke('POST','/api/expenses/receipts',{role:'admin',body:{nature:'SANKI',account:'Counter Cash',receiptType:'other_income',source:'Cash source',amount:100,note:'No proof'}});assert.equal(adminDenied.status,403);
});

test('account adjustments require a reason and support explicit add or deduct entries', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  assert.match(html, /Add account adjustment/);
  assert.match(html, /Reason — required/);
  assert.doesNotMatch(html, /\＋ Top up/);
  const blocked = invoke('POST', '/api/expenses/balances', { role: 'owner', body: { nature: 'SANKI', adjust: { account: 'Counter Cash', direction: 'add', amount: 100 } } });
  assert.equal(blocked.status, 400);
  assert.match(blocked.body.error, /reason is required/i);
  const before = invoke('GET', '/api/expenses/balances', { query: { nature: 'SANKI' }, role: 'owner' }).body.accounts.find(a => a.name === 'Counter Cash').balance;
  assert.equal(invoke('POST', '/api/expenses/balances', { role: 'owner', body: { nature: 'SANKI', adjust: { account: 'Counter Cash', direction: 'add', amount: 500, date: '2026-08-22', note: 'Cash introduced', proof: '/api/expenses/photo/adjust.jpg' } } }).status, 200);
  assert.equal(invoke('POST', '/api/expenses/balances', { role: 'owner', body: { nature: 'SANKI', adjust: { account: 'Counter Cash', direction: 'deduct', amount: 125, date: '2026-08-22', note: 'Counting correction' } } }).status, 200);
  const after = invoke('GET', '/api/expenses/balances', { query: { nature: 'SANKI' }, role: 'owner' }).body.accounts.find(a => a.name === 'Counter Cash').balance;
  assert.equal(after, before + 375);
  const ledger = invoke('GET', '/api/expenses/account-ledger', { query: { nature: 'SANKI', account: 'Counter Cash' }, role: 'owner' }).body;
  assert.equal(ledger.entries.find(x => x.description === 'Cash introduced').proof, '/api/expenses/photo/adjust.jpg');
  assert.equal(ledger.entries.find(x => x.description === 'Counting correction').debit, 125);
});

test('Services is available to Owner and Prashant but remains hidden from other admins',()=>{
  const owner=invoke('GET','/api/expenses/config',{role:'owner'}).body,prashant=invoke('GET','/api/expenses/config',{role:'admin'}).body,otherAdmin=invoke('GET','/api/expenses/config',{role:'admin',username:'other-admin'}).body;
  for(const collection of ['accountsByNature','ledgerAccountsByNature','transferAccountsByNature','payingAccountsByNature','vendorPaymentAccountsByNature'])assert.ok(owner[collection].SANKI.includes('Services'),collection+' does not expose Services to Owner');
  for(const collection of ['accountsByNature','ledgerAccountsByNature','transferAccountsByNature','payingAccountsByNature','vendorPaymentAccountsByNature'])assert.ok(prashant[collection].SANKI.includes('Services'),collection+' does not expose Services to Prashant');
  for(const collection of ['accountsByNature','ledgerAccountsByNature','transferAccountsByNature','payingAccountsByNature','vendorPaymentAccountsByNature'])assert.equal(otherAdmin[collection].SANKI.includes('Services'),false,collection+' exposed Services to another Admin');
  const receipt=invoke('POST','/api/expenses/receipts',{role:'admin',body:{nature:'SANKI',account:'Services',receiptType:'other_income',category:'Other Income',source:'Service customer',amount:1200,date:'2026-10-03',note:'Consulting receipt',proof:'/api/expenses/photo/services-receipt.jpg'}});assert.equal(receipt.status,200,JSON.stringify(receipt.body));
  const transfer=invoke('POST','/api/expenses/transfers',{role:'admin',body:{fromNature:'SANKI',toNature:'SANKI',fromAccount:'Services',toAccount:'Axis Bank 3448',classification:'internal_transfer',amount:200,date:'2026-10-03',note:'Move service funds',proof:'/api/expenses/photo/services-transfer.jpg'}});assert.equal(transfer.status,200,JSON.stringify(transfer.body));
  const expense=invoke('POST','/api/expenses',{role:'owner',body:{nature:'SANKI',ledger:'FOOD EXPENSE',vendor:'Service supplies',amount:100,billPhoto:'/api/expenses/photo/services-bill.jpg',qrPhoto:'/api/expenses/photo/services-qr.jpg',paymentType:'UPI'}}).body.expense;invoke('POST','/api/expenses/:id',{role:'owner',params:{id:expense.id},body:{ledger:'FOOD EXPENSE'}});invoke('POST','/api/expenses/:id/approve',{role:'owner',params:{id:expense.id}});
  const paid=invoke('POST','/api/expenses/vendor-payments/batch',{role:'admin',body:{expenseIds:[expense.id],account:'Services',amount:100,date:'2026-10-03',paymentProof:'/api/expenses/photo/services-payment.jpg'}});assert.equal(paid.status,200,JSON.stringify(paid.body));
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'admin',query:{nature:'SANKI',account:'Services'}});assert.equal(ledger.status,200);assert.ok(ledger.body.entries.some(x=>x.id===receipt.body.receipt.id&&x.credit===1200));assert.ok(ledger.body.entries.some(x=>x.id===transfer.body.transfer.id&&x.debit===200));assert.ok(ledger.body.entries.some(x=>x.id===expense.id+'/PAY-001'&&x.debit===100));
  assert.equal(invoke('GET','/api/expenses/account-ledger',{role:'admin',username:'other-admin',query:{nature:'SANKI',account:'Services'}}).status,403);
});

test('Prashant Counter Cash adjustments remain pending until Owner approval', () => {
  const before=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI'}}).body.accounts.find(x=>x.name==='Counter Cash').balance;
  const requested=invoke('POST','/api/expenses/balances',{role:'admin',body:{nature:'SANKI',adjust:{account:'Counter Cash',direction:'deduct',amount:6686,date:'2026-09-29',note:'Personal use from Counter Cash'}}});
  assert.equal(requested.status,202);assert.equal(requested.body.approvalPending,true);assert.equal(requested.body.request.kind,'counter_cash_adjustment');
  const unchanged=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI'}}).body.accounts.find(x=>x.name==='Counter Cash').balance;assert.equal(unchanged,before);
  const denied=invoke('POST','/api/expenses/requests/:id/decide',{role:'admin',params:{id:requested.body.request.id},body:{approve:true}});assert.equal(denied.status,403);
  const approved=invoke('POST','/api/expenses/requests/:id/decide',{role:'owner',params:{id:requested.body.request.id},body:{approve:true}});assert.equal(approved.status,200);assert.ok(approved.body.request.adjustmentId);
  const after=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI'}}).body.accounts.find(x=>x.name==='Counter Cash').balance;assert.equal(after,before-6686);
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Counter Cash'}}).body;const row=ledger.entries.find(x=>x.id===approved.body.request.adjustmentId);assert.equal(row.debit,6686);assert.match(row.description,/Personal use/);
});

test('a rejected Prashant Counter Cash adjustment never changes the ledger',()=>{
  const before=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI'}}).body.accounts.find(x=>x.name==='Counter Cash').balance;
  const requested=invoke('POST','/api/expenses/balances',{role:'admin',body:{nature:'SANKI',adjust:{account:'Counter Cash',direction:'add',amount:900,date:'2026-09-29',note:'Cash count correction'}}});assert.equal(requested.status,202);
  assert.equal(invoke('POST','/api/expenses/requests/:id/decide',{role:'owner',params:{id:requested.body.request.id},body:{approve:false}}).status,200);
  const after=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI'}}).body.accounts.find(x=>x.name==='Counter Cash').balance;assert.equal(after,before);
});

test('Owner can delete only an unreconciled manual adjustment with a required audit reason',()=>{
  const created=invoke('POST','/api/expenses/balances',{role:'owner',body:{nature:'SANKI',adjust:{account:'Counter Cash',direction:'add',amount:300,date:'2026-09-29',note:'Mistaken customer extra'}}});assert.equal(created.status,200);
  const ledgerBefore=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Counter Cash'}}).body,entry=ledgerBefore.entries.find(x=>x.description==='Mistaken customer extra');assert.equal(entry.credit,300);assert.equal(entry.deletable,true);
  assert.equal(invoke('DELETE','/api/expenses/ledger-entry/:id',{role:'admin',params:{id:entry.id},body:{reason:'Duplicate'}}).status,403);
  assert.equal(invoke('DELETE','/api/expenses/ledger-entry/:id',{role:'owner',params:{id:entry.id},body:{}}).status,400);
  const removed=invoke('DELETE','/api/expenses/ledger-entry/:id',{role:'owner',params:{id:entry.id},body:{reason:'Entered twice'}});assert.equal(removed.status,200);
  const ledgerAfter=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Counter Cash'}}).body;assert.equal(ledgerAfter.entries.some(x=>x.id===entry.id),false);
  const auditRows=invoke('GET','/api/expenses/audit-log',{role:'owner'}).body.entries||[];assert.ok(auditRows.some(x=>x.subjectId===entry.id&&x.action==='LEDGER_ENTRY_DELETED'&&x.note==='Entered twice'));
});

test('date-range spending dashboard shows only actual payment transactions', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  assert.doesNotMatch(html, /<label>Breakdown by<\/label>/);
  assert.match(html, /Actual expenses paid/);
  assert.match(html, /id="sd_account"/);
  assert.match(html, /id="sd_category"/);
  assert.match(html, /id="sd_category_go">Show spending by category/);
  assert.doesNotMatch(html, /id="sd_view"/);
  const created = historicalClaim({ body: {
    vendor: 'Dashboard Vendor', amount: 900, date: '2026-08-20', billPhoto: '/api/expenses/photo/dash-bill.jpg', paymentType: 'Credit'
  } });
  invoke('POST', '/api/expenses/:id', { params: { id: created.body.expense.id }, body: { ledger: 'FOOD EXPENSE' }, role: 'owner' });
  invoke('POST', '/api/expenses/:id/approve', { params: { id: created.body.expense.id }, role: 'owner' });
  invoke('POST', '/api/expenses/:id/pay', { params: { id: created.body.expense.id }, body: { amount:339, account:'Counter Cash', date:'2026-08-20', paymentProof:'/api/expenses/photo/dashboard-pay.jpg' }, role:'owner' });
  const personal = invoke('POST', '/api/expenses', { role: 'owner', body: { nature: 'PERSONAL', ledger: 'FOOD EXPENSE', vendor: 'Private Dashboard Vendor', amount: 100, date: '2026-08-20', billPhoto: '/api/expenses/photo/private-dash.jpg', paymentType: 'Credit' } });
  invoke('POST', '/api/expenses/:id/approve', { params: { id: personal.body.expense.id }, role: 'owner' });
  const owner = invoke('GET', '/api/expenses/spending-dashboard', { query: { from: '2026-08-20', to: '2026-08-20' }, role: 'owner' });
  assert.equal(owner.status, 200);
  assert.ok(owner.body.totalPaid >= 339);
  const payment = owner.body.payments.find(x => x.id === created.body.expense.id);
  assert.equal(payment.amount, 339);
  assert.equal(payment.account, 'Counter Cash');
  assert.equal(payment.proof, '/api/expenses/photo/dashboard-pay.jpg');
  assert.equal(payment.reference, created.body.expense.id + '/PAY-001');
  const byCategory=invoke('GET','/api/expenses/spending-dashboard',{query:{from:'2026-08-20',to:'2026-08-20',category:'FOOD EXPENSE'},role:'owner'}).body;
  assert.ok(byCategory.payments.length>0);
  assert.ok(byCategory.payments.every(x=>x.category==='FOOD EXPENSE'));
  const admin = invoke('GET', '/api/expenses/spending-dashboard', { query: { from: '2026-08-20', to: '2026-08-20' }, role: 'admin' });
  assert.equal(admin.status, 200);
  assert.equal(admin.body.payments.some(x => x.entity === 'PERSONAL'), false);
  const claimant = invoke('GET', '/api/expenses/spending-dashboard', { role: 'claimant' });
  assert.equal(claimant.status, 403);
});

test('spending dashboard category creation uses explicit management permission and the approved catalog', () => {
  const config=invoke('GET','/api/expenses/config',{role:'owner'}).body;
  const name='Dashboard Added Category',group=config.categoryGroups[0]||'';
  const blocked=invoke('POST','/api/expenses/custom-ledgers',{role:'admin',username:'ordinary-admin',body:{name,type:'variable',group}});
  assert.equal(blocked.status,403);
  assert.equal(invoke('GET','/api/expenses/config',{role:'admin',username:'ordinary-admin'}).body.canManageCategories,false);
  assert.equal(invoke('GET','/api/expenses/config',{role:'admin',username:'prashant'}).body.canManageCategories,true);
  const created=invoke('POST','/api/expenses/custom-ledgers',{role:'admin',username:'prashant',body:{name,type:'variable',group}});
  assert.equal(created.status,200,JSON.stringify(created.body));
  assert.equal(created.body.ledger.name,name);
  assert.equal(created.body.ledger.group,group);
  const refreshed=invoke('GET','/api/expenses/config',{role:'owner'}).body;
  assert.ok(refreshed.ledgers.some(x=>x.name===name&&x.group===group));
});

test('receivables support partial collections and credit the receiving account ledger', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  assert.match(html, /data-t="receivables"/);
  assert.match(html, /Record money received/);
  assert.match(html, /el\('rc_note'\)\.removeAttribute\('placeholder'\)/);
  const before = invoke('GET', '/api/expenses/balances', { query: { nature: 'SANKI' }, role: 'owner' }).body.accounts.find(a => a.name === 'Counter Cash').balance;
  const created = invoke('POST', '/api/expenses/receivables', { role: 'owner', body: { nature:'SANKI',party:'Refund Vendor',reason:'Purchase refund',amount:1000,date:'2026-08-20',dueDate:'2026-08-25' } });
  assert.equal(created.status, 200);
  const blocked = invoke('POST', '/api/expenses/receivables/:id/receive', { params:{id:created.body.receivable.id},role:'owner',body:{amount:400,account:'Counter Cash'} });
  assert.equal(blocked.status, 400);
  assert.match(blocked.body.error,/proof is required/i);
  const partial = invoke('POST', '/api/expenses/receivables/:id/receive', { params:{id:created.body.receivable.id},role:'owner',body:{amount:400,account:'Counter Cash',date:'2026-08-22',proof:'/api/expenses/photo/collection.jpg'} });
  assert.equal(partial.body.receivable.status,'partially_received');
  const list = invoke('GET','/api/expenses/receivables',{query:{nature:'SANKI'},role:'owner'}).body;
  assert.equal(list.receivables.find(x=>x.id===created.body.receivable.id).receivedAmount,400);
  const after = invoke('GET', '/api/expenses/balances', { query: { nature: 'SANKI' }, role: 'owner' }).body.accounts.find(a => a.name === 'Counter Cash').balance;
  assert.equal(after,before+400);
  const ledger=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Counter Cash'},role:'owner'}).body;
  assert.equal(ledger.entries.find(x=>x.id===created.body.receivable.id+'/COL-001').credit,400);
  const personal=invoke('POST','/api/expenses/receivables',{role:'owner',body:{nature:'PERSONAL',party:'Private',reason:'Loan return',amount:100}});
  assert.equal(personal.status,200);
  assert.equal(invoke('GET','/api/expenses/receivables',{query:{nature:'PERSONAL'},role:'admin'}).status,403);
});

test('Shopify history is filtered by the permanent accounting reset boundary', () => {
  const pl = fs.readFileSync(path.join(__dirname, '..', 'modules', 'pl.js'), 'utf8');
  const orders = fs.readFileSync(path.join(__dirname, '..', 'modules', 'orders.js'), 'utf8');
  assert.match(pl, /accounting-boundary\.json/);
  assert.match(pl, /filter\(o => !startAt/);
  assert.match(orders, /const resetBoundary = accountingStartAt\(\)/);
  assert.match(orders, /Order predates the accounting reset/);
});

test('Telegram setup is Owner-only and supports per-user notification management', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  const telegram = fs.readFileSync(path.join(__dirname, '..', 'modules', 'telegram.js'), 'utf8');
  assert.match(html, /cfg\.isOwner\?'<div class="card"><b>Telegram notifications \(Owner only\)/);
  assert.match(html, /id="telegramUser"/);
  assert.match(html, /Test all linked accounts/);
  assert.match(html, /Disconnect all/);
  assert.match(html, /Add another Telegram/);
  assert.match(html, /Disconnect this account/);
  assert.doesNotMatch(html, /Link your own Telegram/);
  assert.match(telegram, /router\.post\('\/api\/telegram\/link'.*if\(!owner\(req\)\)/);
  assert.match(telegram, /router\.post\('\/api\/telegram\/test'.*if\(!owner\(req\)\)/);
  assert.match(telegram, /router\.post\('\/api\/telegram\/unlink'.*if\(!owner\(req\)\)/);
});

test('one app user can retain multiple Telegram notification accounts', () => {
  const { chatIdsForUser, linkedAccounts } = require('../modules/telegram');
  assert.deepEqual(chatIdsForUser({ userChats:{prashant:'111'} }, 'Prashant'), ['111']);
  const multi={userChats:{prashant:['111','222','111']},chatMeta:{'111':{telegramName:'Prashant phone'},'222':{telegramName:'Office Telegram'}}};
  assert.deepEqual(chatIdsForUser(multi,'prashant'),['111','222']);
  assert.deepEqual(linkedAccounts(multi),[{username:'prashant',count:2,connections:[{chatId:'111',label:'Prashant phone',linkedAt:''},{chatId:'222',label:'Office Telegram',linkedAt:''}]}]);
});

test('Owner Telegram narration and screenshot OCR create one categorized paid PERSONAL expense', () => {
  const {parsePersonalCaption,parsePersonalIntent,isHotel0992Caption,parsePaymentOcr,parseReceiptOcr,inferPersonalCategory,applyCaptureEdit,applyBatchCaptureEdit,capturePreview,batchCapturePreview,personalMenu,personalAccountButtons,personalTransferPreview}=require('../modules/telegram');
  const menu=personalMenu();assert.deepEqual(menu.inline_keyboard.flat().map(x=>x.text),['🔁 Transfer','💳 Expense','💰 Money received','💵 Cash expense','🪙 Cash received']);
  const accounts=personalAccountButtons(['IndusInd Bank 7883','ICICI Bank 0993','ICICI Bank 0992'],'single');assert.equal(accounts.inline_keyboard.length,4);assert.match(accounts.inline_keyboard[0][0].callback_data,/pm:account:single:0/);
  assert.match(personalTransferPreview({payload:{fromAccount:'IndusInd Bank 7883',toAccount:'Namita 5464',amount:15000,date:'2026-09-14'}}),/IndusInd Bank 7883[\s\S]*Namita 5464[\s\S]*₹15,000/);
  const parsed=parsePersonalCaption('Personal | Nanny salary August | ICICI 0993 | ₹27,500');
  assert.deepEqual(parsed,{ok:true,amount:27500,account:'ICICI 0993',particulars:'Nanny salary August',date:''});
  assert.deepEqual(parsePersonalCaption('Personal Food tip 0993 200'),{ok:true,amount:200,account:'0993',particulars:'Food tip',date:''});
  assert.equal(parsePersonalCaption('Personal | Nanny salary').ok,false);
  assert.deepEqual(parsePersonalIntent('Food tip'),{ok:true,particulars:'Food tip',received:false,cash:false,upi:false,amount:0});
  assert.deepEqual(parsePersonalIntent('food tip 200'),{ok:true,particulars:'food tip',received:false,cash:false,upi:false,amount:200});
  assert.deepEqual(parsePersonalIntent('personal cash Nanny payment 27500'),{ok:true,particulars:'Nanny payment',received:false,cash:true,upi:false,amount:27500});
  assert.deepEqual(parsePersonalIntent('Personal upi Received Refund from Mukesh'),{ok:true,particulars:'Refund from Mukesh',received:true,cash:false,upi:true,amount:0});
  assert.equal(parsePersonalIntent('SAMAST electrician payment').ok,false);
  assert.equal(isHotel0992Caption('0992'),true);
  assert.equal(isHotel0992Caption('09-9-2'),true);
  assert.equal(isHotel0992Caption('0993'),false);
  const hotelBatch={kind:'receipt_batch',items:[{amount:2500,date:'2026-09-10',source:'Hotel Vardan'},{amount:4000,date:'2026-09-10',source:'Hotel Vardan'}]};
  assert.match(batchCapturePreview(hotelBatch),/2 screenshots · Total <b>₹6,500<\/b>/);
  assert.equal(applyBatchCaptureEdit(hotelBatch,'2 Amount 4500'),true);assert.equal(hotelBatch.items[1].amount,4500);
  assert.equal(applyBatchCaptureEdit(hotelBatch,'1 Date 2026-09-09'),true);assert.equal(hotelBatch.items[0].date,'2026-09-09');
  const ocr=parsePaymentOcr('Transaction Successful\n23 August 2026 at 4:14 PM\nPaid to\nMr MUKESH KUMAR ₹200\nDebited from\nXXXXXXXXXXX93 ₹200\nUTR: 412656746520');
  assert.equal(ocr.amount,200);assert.equal(ocr.amountConfidence,true);assert.equal(ocr.account,'93');assert.equal(ocr.recipient,'Mr MUKESH KUMAR');assert.equal(ocr.date,'2026-08-23');
  const safeOcr=parsePaymentOcr('Transaction Successful\nPaid to\nFOOD RESTAURANT 35190\nAmount ₹5,000.50\nDebited from XXXXX0993\n₹5,000.50\nUTR 351901234567');
  assert.equal(safeOcr.amount,5000.5,'OCR must ignore trailing account/UTR-like numbers and preserve paise');
  assert.equal(safeOcr.amountConfidence,true);
  const ambiguousOcr=parsePaymentOcr('Payment successful\nPaid to ZOMATO ₹35,121\nAvailable balance ₹5,121');
  assert.equal(ambiguousOcr.amountConfidence,false,'conflicting screenshot amounts must require owner confirmation');
  assert.deepEqual(inferPersonalCategory('Food tip',ocr.recipient),{ledger:'Food & Dining',confidence:true});
  const input={amount:200,account:'93',particulars:'Food tip',vendor:ocr.recipient,ledger:'Food & Dining',needsReview:false,ocrText:ocr.text,username:'gaganlambasanki',proof:'/api/expenses/photo/personal-telegram.jpg',sourceKey:'telegram:owner:file-1',rawNarration:'Personal Food tip'};
  const created=createTelegramPersonalExpense(input);
  assert.equal(created.success,true);assert.equal(created.expense.nature,'PERSONAL');assert.equal(created.expense.status,'paid');assert.equal(created.expense.account,'ICICI Bank 0993');assert.equal(created.expense.approvedBy,'gaganlambasanki');assert.equal(created.expense.telegramNeedsReview,false);assert.equal(created.expense.ledger,'Food & Dining');
  const corrected=invoke('POST','/api/expenses/:id',{role:'owner',params:{id:created.expense.id},body:{amount:121,requestedAmount:121,paidAlready:true,paymentType:'UPI',personalAccount:'ICICI Bank 0993',editReason:'Correct Telegram OCR amount'}});
  assert.equal(corrected.status,200);assert.equal(corrected.body.expense.amount,121);assert.equal(corrected.body.expense.paidAmount,121);assert.equal(corrected.body.expense.personalPaidAmount,121);assert.equal(corrected.body.expense.payments.find(p=>p.personalFunds).amount,121);
  const adminAmountEdit=invoke('POST','/api/expenses/:id',{role:'admin',params:{id:created.expense.id},body:{amount:122,requestedAmount:122,editReason:'Admin tries amount change'}});
  assert.equal(adminAmountEdit.status,403);assert.match(adminAmountEdit.body.error,/Only the Owner/);
  const vendors=invoke('GET','/api/expenses/vendors',{role:'owner',query:{nature:'PERSONAL'}}).body.vendors;assert.ok(vendors.some(v=>v.name==='Mr MUKESH KUMAR'));
  assert.match(fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8'),/NEEDS REVIEW/);
  const duplicate=createTelegramPersonalExpense(input);assert.equal(duplicate.duplicate,true);assert.equal(duplicate.expense.id,created.expense.id);
  const draft={kind:'expense',payload:{amount:35000,account:'93',particulars:'Food restaurant',vendor:'Restaurant',ledger:'Food & Dining'}};
  assert.match(capturePreview(draft),/Nothing is recorded until you press Confirm/);
  assert.equal(applyCaptureEdit(draft,'Amount 5000'),true);assert.equal(draft.payload.amount,5000);
  assert.equal(applyCaptureEdit(draft,'Amount 94.5'),true);assert.equal(draft.payload.amount,94.5);assert.match(capturePreview(draft),/₹94\.5/);
  assert.equal(applyCaptureEdit(draft,'Account 0992'),true);assert.equal(draft.payload.account,'0992');
  assert.equal(applyCaptureEdit(draft,'Particulars Dinner restaurant'),true);assert.equal(draft.payload.particulars,'Dinner restaurant');
  const telegramSource=fs.readFileSync(path.join(__dirname,'..','modules','telegram.js'),'utf8');
  assert.match(telegramSource,/callback_data:'personal_confirm'/);assert.match(telegramSource,/allowed_updates:\['message','callback_query'\]/);
  const received=parseReceiptOcr('Money received\n23 August 2026\nReceived from\nMukesh Kumar ₹1,500\nCredited to\nXXXXXXXXXXX93');
  assert.deepEqual({amount:received.amount,account:received.account,source:received.source,date:received.date},{amount:1500,account:'93',source:'Mukesh Kumar',date:'2026-08-23'});
  const receipt=createTelegramPersonalReceipt({amount:received.amount,account:received.account,source:'Refund from Mukesh',date:received.date,proof:'/api/expenses/photo/received.jpg',username:'gaganlambasanki',sourceKey:'telegram:owner:receipt-1',ocrText:received.text});
  assert.equal(receipt.success,true);assert.equal(receipt.receipt.account,'ICICI Bank 0993');assert.equal(receipt.receipt.nature,'PERSONAL');assert.equal(receipt.receipt.receiptType,'refund');
});

test('Prashant Telegram menu records a screenshot-first paid expense only after selected account and category', () => {
  const categories=telegramBusinessCategories();
  assert.ok(categories.includes('PETROL'));
  const input={username:'prashant',nature:'SANKI',vendor:'Fuel Station',particulars:'Petrol',ledger:'PETROL',amount:720,account:'Prashant Axis 3645',proof:'/api/expenses/photo/quick-paid.jpg',sourceKey:'telegram-quick:test-1'};
  const created=createTelegramBusinessPaidExpense(input);
  assert.equal(created.success,true);
  assert.equal(created.expense.status,'paid');
  assert.equal(created.expense.account,'Prashant Axis 3645');
  assert.equal(created.expense.approvedBy,'prashant');
  assert.equal(created.expense.payments[0].proof,input.proof);
  assert.equal(createTelegramBusinessPaidExpense(input).duplicate,true);
  assert.equal(createTelegramBusinessPaidExpense({...input,sourceKey:'telegram-quick:test-2',account:'Axis Bank 3448'}).success,false);
  const telegramSource=fs.readFileSync(path.join(__dirname,'..','modules','telegram.js'),'utf8');
  assert.match(telegramSource,/Attach the payment screenshot now/);
  assert.match(telegramSource,/Prashant Axis 3645','Prashant Cash','Counter Cash/);
  assert.match(telegramSource,/Best matching categories/);
});

test('all entities use the approved catalog without changing historical records',()=>{
  const file=path.join(tempDir,'expenses.json'),raw=fs.readFileSync(file),s=JSON.parse(raw),plan=require('../modules/sanki-category-plan.json'),final=require('../modules/sanki-category-finalization');
  s.sankiCategoryCatalog={version:plan.version,categories:[...plan.catalog,...final.additions]};
  s.oneTimeMigrations[final.KEY]={appliedAt:'test'};
  fs.writeFileSync(file,JSON.stringify(s));
  try{
    const before=JSON.stringify(s.expenses),config=invoke('GET','/api/expenses/config',{role:'owner'}).body;
    for(const nature of ['SANKI','PERSONAL','SAMAST']){
      assert.equal(config.ledgersByNature[nature].length,73);
      assert.deepEqual(config.ledgersByNature[nature],config.ledgersByNature.SANKI);
      assert.ok(!config.ledgersByNature[nature].some(x=>x.name==='Flex Board Expense-A3'||x.name==='Food & Dining'));
      const rejected=invoke('POST','/api/expenses',{role:'owner',body:{nature,ledger:'Food & Dining',amount:10,vendor:'Test'}});
      assert.equal(rejected.status,400);assert.match(rejected.body.error,/approved category/);
    }
    assert.equal(JSON.stringify(JSON.parse(fs.readFileSync(file)).expenses),before);
  }finally{fs.writeFileSync(file,raw);}
});

test('only Admin or Owner can add a missing category during review', () => {
  const created = invoke('POST', '/api/expenses', { body: {
    ledger: 'FOOD EXPENSE', vendor: 'Vendor Corrected', amount: 90,
    billPhoto: '/api/expenses/photo/bill.jpg', paymentType: 'Cash'
  } });
  const denied = invoke('POST', '/api/expenses/:id', { params: { id: created.body.expense.id }, body: { ledger: 'New Review Category' }, role: 'accounting' });
  assert.equal(denied.status, 403);
  const added = invoke('POST', '/api/expenses/:id', { params: { id: created.body.expense.id }, body: { ledger: 'New Review Category', type: 'running' }, role: 'owner' });
  assert.equal(added.status, 200);
  assert.equal(added.body.expense.ledger, 'New Review Category');
  const config = invoke('GET', '/api/expenses/config', { role: 'owner' }).body;
  assert.ok(config.ledgers.some(l => l.name === 'New Review Category' && l.type === 'running'));
});

test('personally paid expense becomes reimbursement pending only after approval', () => {
  const created = invoke('POST', '/api/expenses', { body: {
    ledger: 'FOOD EXPENSE', vendor: 'Personal Vendor', amount: 500, billPhoto: '/api/expenses/photo/bill.jpg',
    paidAlready: true, paymentType: 'UPI', personalAccount: 'Arshpreet 1919', personalPaymentProof: '/api/expenses/photo/personal.jpg'
  } });
  assert.equal(created.status, 200);
  assert.equal(created.body.expense.reimbursementStatus, 'awaiting_approval');
  invoke('POST', '/api/expenses/:id', { params: { id: created.body.expense.id }, body: { ledger: 'FOOD EXPENSE' }, role: 'owner' });
  const approved = invoke('POST', '/api/expenses/:id/approve', { params: { id: created.body.expense.id }, role: 'accounting' });
  assert.equal(approved.body.expense.reimbursementStatus, 'pending');
  assert.equal(approved.body.expense.status, 'paid');
  assert.equal(approved.body.expense.vendorPaymentCompleted, true);
  const blocked = invoke('POST', '/api/expenses/:id/reimburse', { params: { id: created.body.expense.id }, body: { amount: 500 }, role: 'accounting' });
  assert.equal(blocked.status, 400);
  const reimbursed = invoke('POST', '/api/expenses/:id/reimburse', { params: { id: created.body.expense.id }, body: { amount: 500, account: 'Counter Cash', paymentProof: '/api/expenses/photo/reimburse.jpg' }, role: 'admin' });
  assert.equal(reimbursed.body.expense.reimbursementStatus, 'reimbursed');
  assert.equal(reimbursed.body.expense.paidAmount, 500);
});

test('contract advance remains the first vendor payment while later part-payments and reimbursement stay independent',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.readFileSync(file,'utf8');
  try{
    const beforeSheet=invoke('GET','/api/expenses/balance-sheet',{role:'owner',query:{nature:'SANKI',asOf:'2099-01-01'}}).body;
    const created=invoke('POST','/api/expenses',{body:{nature:'SANKI',vendor:'Contract Part Payment Vendor',amount:86400,isInstallment:true,requestedAmount:11000,billPhoto:'/api/expenses/photo/contract.jpg',paidAlready:true,paymentType:'UPI',personalAccount:'Arshpreet 1919',personalPaymentProof:'/api/expenses/photo/contract-advance.jpg'}});
    assert.equal(created.status,200,JSON.stringify(created.body));
    const id=created.body.expense.id;
    assert.equal(created.body.expense.paidAmount,11000);assert.equal(created.body.expense.payments.length,1);assert.equal(created.body.expense.payments[0].personalFunds,true);
    assert.equal(invoke('POST','/api/expenses/:id',{params:{id},body:{ledger:'FOOD EXPENSE'},role:'owner'}).status,200);
    const approved=invoke('POST','/api/expenses/:id/approve',{params:{id},role:'owner'});
    assert.equal(approved.status,200,JSON.stringify(approved.body));assert.equal(approved.body.expense.status,'partially_paid');assert.equal(approved.body.expense.reimbursementStatus,'pending');
    const next=invoke('POST','/api/expenses/:id/pay',{params:{id},role:'owner',body:{amount:10000,account:'Axis Bank 3448',date:'2026-12-15',paymentType:'UPI',paymentProof:'/api/expenses/photo/contract-second.jpg',note:'Second contract part-payment'}});
    assert.equal(next.status,200,JSON.stringify(next.body));const expense=next.body.expense;
    assert.equal(expense.paidAmount,21000);assert.equal(86400-expense.paidAmount,65400);assert.equal(expense.personalPaidAmount,11000);assert.equal(expense.reimbursementStatus,'pending');assert.equal(expense.fundedBy,'mixed');assert.equal(expense.payments.length,2);
    const afterSheet=invoke('GET','/api/expenses/balance-sheet',{role:'owner',query:{nature:'SANKI',asOf:'2099-01-01'}}).body;
    assert.equal(Math.round((afterSheet.liabilities.vendorPayables-beforeSheet.liabilities.vendorPayables)*100)/100,65400,'only the unpaid contract balance remains payable to the vendor');
    assert.equal(Math.round((afterSheet.liabilities.reimbursements-beforeSheet.liabilities.reimbursements)*100)/100,11000,'the claimant reimbursement remains separately payable');
    const html=fs.readFileSync(path.join(__dirname,'../public/expenses.html'),'utf8');assert.match(html,/Record next payment/);assert.doesNotMatch(html,/status==='partially_paid'\)\&\&!e\.paidAlready/);
  }finally{fs.writeFileSync(file,baseline);}
});

test('EX-01931 repair uses only its exact saved UPI evidence and is idempotent',()=>{
  const proof='/api/expenses/photo/1797089199167-0346c54112d4.jpg',expense={id:'EX-01931',date:'2026-12-12',particulars:'',amount:86400,isInstallment:true,requestedAmount:11000,nature:'SANKI',type:'variable',ledger:'Fittings',vendor:'Chaggar engineering work',claimant:'arshpreet',createdBy:'arshpreet',fundedBy:'claimant',paymentType:'UPI',purchasePaymentProof:proof,purchasePaymentProofs:[proof],paidAlready:true,personalPaidAmount:11000,reimbursementStatus:'pending',reimbursementAmount:0,reimbursementPayments:[],status:'approved',paidAmount:0,payments:[],createdAt:'2026-12-12T15:26:39.813Z',approvedAt:'2026-12-12T16:07:48.575Z',approvedBy:'prashant',vendorPaymentCompleted:false};
  const store={expenses:{'EX-01931':expense},oneTimeMigrations:{},auditLog:[],auditSeq:0,vendorAdvances:[],expenseRefunds:[]};
  assert.equal(applyEx01931ContractAdvanceRepair(store),true);assert.equal(expense.status,'partially_paid');assert.equal(expense.paidAmount,11000);assert.equal(expense.personalPaidAmount,11000);assert.equal(expense.reimbursementStatus,'pending');assert.equal(expense.payments.length,1);assert.equal(expense.payments[0].account,'Arshpreet 1919');assert.equal(expense.payments[0].bankReference,'671229268075');assert.equal(expense.payments[0].proof,proof);assert.equal(expense.payments[0].personalFunds,true);assert.equal(store.auditLog.at(-1).action,'CONTRACT_ADVANCE_PAYMENT_RESTORED');
  assert.equal(applyEx01931ContractAdvanceRepair(store),false);assert.equal(expense.payments.length,1,'the verified advance is never duplicated');
});

test('approval fails closed when a claimant-paid advance loses its linked payment evidence',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.readFileSync(file,'utf8');
  try{
    const created=invoke('POST','/api/expenses',{body:{nature:'SANKI',vendor:'Incomplete Contract Vendor',amount:20000,isInstallment:true,requestedAmount:5000,billPhoto:'/api/expenses/photo/incomplete-contract.jpg',paidAlready:true,paymentType:'UPI',personalAccount:'Arshpreet 1919',personalPaymentProof:'/api/expenses/photo/incomplete-contract-advance.jpg'}});
    const id=created.body.expense.id;assert.equal(invoke('POST','/api/expenses/:id',{params:{id},body:{ledger:'FOOD EXPENSE'},role:'owner'}).status,200);
    const stored=JSON.parse(fs.readFileSync(file,'utf8'));stored.expenses[id].payments=[];stored.expenses[id].paidAmount=0;fs.writeFileSync(file,JSON.stringify(stored));
    const blocked=invoke('POST','/api/expenses/:id/approve',{params:{id},role:'owner'});assert.equal(blocked.status,409);assert.match(blocked.body.error,/claimant-paid advance is incomplete/i);
    const unchanged=JSON.parse(fs.readFileSync(file,'utf8')).expenses[id];assert.equal(unchanged.approvedAt,null);assert.equal(unchanged.payments.length,0);
  }finally{fs.writeFileSync(file,baseline);}
});

test('Owner can reimburse a SAMAST claimant from an authorised SANKI account', () => {
  const created=invoke('POST','/api/expenses',{role:'owner',body:{nature:'SAMAST',ledger:'KN Expenses',vendor:'Batra Paints',amount:720,billPhoto:'/api/expenses/photo/batra.jpg',paidAlready:true,paymentType:'UPI',personalAccount:'Arshpreet 1919',personalPaymentProof:'/api/expenses/photo/arshpreet-pay.jpg'}});
  assert.equal(created.status,200);
  invoke('POST','/api/expenses/:id',{params:{id:created.body.expense.id},body:{ledger:'KN Expenses'},role:'owner'});
  invoke('POST','/api/expenses/:id/approve',{params:{id:created.body.expense.id},role:'owner'});
  const reimbursed=invoke('POST','/api/expenses/:id/reimburse',{params:{id:created.body.expense.id},role:'owner',body:{amount:720,account:'Prashant Axis 3645',paymentProof:'/api/expenses/photo/prashant-reimburse.jpg'}});
  assert.equal(reimbursed.status,200);
  assert.equal(reimbursed.body.expense.reimbursementStatus,'reimbursed');
  assert.equal(reimbursed.body.expense.reimbursementPayments.at(-1).account,'Prashant Axis 3645');
  assert.deepEqual(reimbursed.body.expense.reimbursementPayments.at(-1).accountNatures,['SANKI']);
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Prashant Axis 3645'}}).body;
  assert.equal(ledger.entries.find(x=>x.id===created.body.expense.id+'/REIM-001').debit,720);
  const claimantLedger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SAMAST',account:'Arshpreet 1919'}}).body;
  assert.equal(claimantLedger.entries.find(x=>x.id===created.body.expense.id+'/PAY-001').debit,720);
  assert.equal(claimantLedger.entries.find(x=>x.id===created.body.expense.id+'/REIM-001/RECEIVED').credit,720);
  assert.equal(claimantLedger.balance,0);
  const reimbursementHistory=invoke('GET','/api/expenses/reimbursements',{role:'owner',query:{status:'reimbursed'}}).body.reimbursements.find(x=>x.id===created.body.expense.id);
  assert.equal(reimbursementHistory.closingBalance,0);
  assert.equal(reimbursementHistory.reimbursementPayments.at(-1).transactionReference,created.body.expense.id+'/REIM-001');
  const claimantSummary=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SAMAST'}}).body;
  assert.equal(claimantSummary.accounts.find(x=>x.name==='Arshpreet 1919').balance,0);
});

test('Owner can undo one incorrect reimbursement and restore it to pending',()=>{
  const made=invoke('POST','/api/expenses',{role:'owner',body:{nature:'SANKI',ledger:'FOOD EXPENSE',vendor:'Incorrect reimbursement',amount:2119,billPhoto:'/api/expenses/photo/bill.jpg',paidAlready:true,paymentType:'UPI',personalAccount:'Arshpreet 1919',personalPaymentProof:'/api/expenses/photo/personal.jpg'}}).body.expense;
  invoke('POST','/api/expenses/:id',{params:{id:made.id},body:{ledger:'FOOD EXPENSE'},role:'owner'});
  invoke('POST','/api/expenses/:id/approve',{params:{id:made.id},role:'owner'});
  const paid=invoke('POST','/api/expenses/:id/reimburse',{params:{id:made.id},role:'owner',body:{amount:2119,account:'Counter Cash',paymentProof:'/api/expenses/photo/reimbursement.jpg'}});
  assert.equal(paid.status,200);
  const denied=invoke('POST','/api/expenses/:id/reimbursements/:paymentId/undo',{params:{id:made.id,paymentId:'REIM-001'},role:'accounting',body:{reason:'Recorded against the wrong payment'}});
  assert.equal(denied.status,403);
  const undone=invoke('POST','/api/expenses/:id/reimbursements/:paymentId/undo',{params:{id:made.id,paymentId:'REIM-001'},role:'owner',body:{reason:'Recorded against the wrong payment'}});
  assert.equal(undone.status,200);
  assert.equal(undone.body.reversedPayment.amount,2119);
  assert.equal(undone.body.expense.reimbursementAmount,0);
  assert.equal(undone.body.expense.reimbursementStatus,'pending');
  assert.equal(undone.body.expense.reimbursementReversals.at(-1).payment.proof,'/api/expenses/photo/reimbursement.jpg');
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Counter Cash'}}).body;
  assert.ok(!ledger.entries.some(x=>x.id===made.id+'/REIM-001'));
});

test('multiple pending expenses can be reimbursed together and debit the paying account ledger',()=>{
  const ids=[410,590].map((amount,i)=>{
    const made=invoke('POST','/api/expenses',{role:'owner',body:{nature:'SANKI',ledger:'FOOD EXPENSE',vendor:'Batch Vendor '+i,amount,billPhoto:'/api/expenses/photo/bill-'+i+'.jpg',paidAlready:true,paymentType:'UPI',personalAccount:'Arshpreet 1919',personalPaymentProof:'/api/expenses/photo/personal-'+i+'.jpg'}}).body.expense;
    invoke('POST','/api/expenses/:id',{params:{id:made.id},body:{ledger:'FOOD EXPENSE'},role:'owner'});invoke('POST','/api/expenses/:id/approve',{params:{id:made.id},role:'owner'});return made.id;
  });
  const paid=invoke('POST','/api/expenses/reimbursements/batch',{role:'owner',body:{expenseIds:ids,account:'Counter Cash',date:'2026-08-24',paymentType:'UPI',paymentProof:'/api/expenses/photo/batch-reimbursement.jpg',note:'Combined claimant transfer'}});
  assert.equal(paid.status,200);assert.equal(paid.body.total,1000);assert.match(paid.body.batchId,/^RB-/);assert.equal(paid.body.expenses.length,2);
  assert.ok(paid.body.expenses.every(e=>e.reimbursementStatus==='reimbursed'&&e.reimbursementPayments.at(-1).batchId===paid.body.batchId));
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Counter Cash',from:'2026-08-22',to:'2026-08-31'}}).body;
  const batchRow=ledger.entries.find(x=>x.id===paid.body.batchId);
  assert.equal(batchRow.debit,1000);assert.equal(batchRow.items.length,2);assert.deepEqual(batchRow.items.map(x=>x.expenseId).sort(),ids.slice().sort());
  assert.equal(ledger.entries.filter(x=>ids.some(id=>x.id.startsWith(id+'/REIM-'))).length,0);
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),draftId='BRD-REIMBURSEMENT-BATCH';
  stored.bankReconciliationDrafts[draftId]={id:draftId,account:'Counter Cash',nature:'SANKI',transactions:[{date:'2026-08-24',description:'Claim reimbursement batch',reference:'BANK-REIM-1000',debit:1000,credit:0,balance:0}],summary:{from:'2026-08-24',to:'2026-08-24',openingBalance:1000,closingBalance:0,totalDebits:1000,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const reconciliation=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId,account:'Counter Cash'}}).body,reimbursementRows=reconciliation.rows.filter(x=>x.app&&(x.app.id===paid.body.batchId||(x.app.sourceIds||[]).some(id=>ids.some(expenseId=>id.startsWith(expenseId+'/REIM-')))));
  assert.equal(reimbursementRows.length,1);assert.equal(reimbursementRows[0].app.id,paid.body.batchId);assert.equal(reimbursementRows[0].app.debit,1000);assert.equal(reimbursementRows[0].app.batchItems.length,2);
});

test('reimbursements UI groups transactions by person before showing expense details',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/class="claim-card reimbursement-person"/);
  assert.match(html,/group\.items\.length\+' transaction'/);
  assert.match(html,/class="reimburse-person-select"/);
  assert.match(html,/Select all pending for /);
  assert.match(html,/Closing balance '\+fmt\(group\.due\)/);
  assert.match(html,/Transaction reference/);
  assert.match(html,/View '\+items\.length\+' reimbursement details/);
  assert.match(html,/item\.transactionReference/);
  assert.match(html,/Reimbursed<\/th><th>Closing balance/);
  assert.match(html,/Split \/ partial/);
  assert.match(html,/The remainder will stay pending and can be included in a later combined reimbursement/);
  assert.match(html,/cfg\.isOwner\?'<button class="btn mini ghost" onclick="openHistoricalReimbursement/);
  assert.match(html,/Final Owner confirmation/);assert.match(html,/No bank or cash ledger will be deducted/);
});

test('only Owner can historically settle old reimbursements without changing an account ledger',()=>{
  const made=invoke('POST','/api/expenses',{role:'owner',body:{nature:'SANKI',ledger:'FOOD EXPENSE',vendor:'Old reimbursed vendor',amount:725,billPhoto:'/api/expenses/photo/old-bill.jpg',paidAlready:true,paymentType:'UPI',personalAccount:'Arshpreet 1919',personalPaymentProof:'/api/expenses/photo/old-personal.jpg'}}).body.expense;
  invoke('POST','/api/expenses/:id',{params:{id:made.id},body:{ledger:'FOOD EXPENSE'},role:'owner'});invoke('POST','/api/expenses/:id/approve',{params:{id:made.id},role:'owner'});
  const route='/api/expenses/reimbursements/historical-settlement',body={expenseIds:[made.id],date:'2026-09-20',reason:'Paid earlier and confirmed by the Owner; old proof is unavailable.'};
  assert.equal(invoke('POST',route,{role:'admin',body}).status,403);assert.equal(invoke('POST',route,{role:'accounting',body}).status,403);
  const before=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448'}}).body.closing;
  const claimantBefore=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Arshpreet 1919'}}).body;
  const balancesBefore=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI'}}).body.accounts.find(x=>x.name==='Arshpreet 1919').balance;
  const settled=invoke('POST',route,{role:'owner',body});assert.equal(settled.status,200);assert.equal(settled.body.ledgerMovementCreated,false);assert.equal(settled.body.total,725);
  const expense=settled.body.expenses[0],payment=expense.reimbursementPayments.at(-1);assert.equal(expense.reimbursementStatus,'reimbursed');assert.equal(payment.historicalSettlement,true);assert.equal(payment.accountingExcluded,true);assert.equal(payment.proof,'');
  const after=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448'}}).body;assert.equal(after.closing,before);assert.equal(after.entries.some(x=>x.id===made.id+'/'+payment.id),false);
  const claimantAfter=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Arshpreet 1919'}}).body;assert.equal(claimantAfter.closing,claimantBefore.closing);assert.equal(claimantAfter.entries.some(x=>x.id===settled.body.batchId||x.id===made.id+'/'+payment.id+'/RECEIVED'),false);
  const balancesAfter=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI'}}).body.accounts.find(x=>x.name==='Arshpreet 1919').balance;assert.equal(balancesAfter,balancesBefore);
  const audit=invoke('GET','/api/expenses/audit-log',{role:'owner',query:{subject:made.id}}).body.records.find(x=>x.id===made.id);assert.ok(audit.timeline.some(x=>x.action==='REIMBURSEMENT_HISTORICALLY_SETTLED'));
});

test('batch reimbursement validates every expense before recording any payment',()=>{
  const made=invoke('POST','/api/expenses',{role:'owner',body:{nature:'SANKI',ledger:'FOOD EXPENSE',vendor:'Atomic Batch Vendor',amount:300,billPhoto:'/api/expenses/photo/atomic.jpg',paidAlready:true,paymentType:'UPI',personalAccount:'Arshpreet 1919',personalPaymentProof:'/api/expenses/photo/atomic-pay.jpg'}}).body.expense;
  invoke('POST','/api/expenses/:id',{params:{id:made.id},body:{ledger:'FOOD EXPENSE'},role:'owner'});invoke('POST','/api/expenses/:id/approve',{params:{id:made.id},role:'owner'});
  const blocked=invoke('POST','/api/expenses/reimbursements/batch',{role:'owner',body:{expenseIds:[made.id,'EX-99999'],account:'Counter Cash',paymentProof:'/api/expenses/photo/batch.jpg'}});
  assert.equal(blocked.status,404);
  const after=invoke('GET','/api/expenses/reimbursements',{role:'owner',query:{status:'pending'}}).body.reimbursements.find(e=>e.id===made.id);
  assert.equal(after.reimbursementAmount,0);assert.equal(after.reimbursementStatus,'pending');
});

test('personally paid non-cash expense requires the account used and cash is named automatically', () => {
  const missing = invoke('POST', '/api/expenses', { body: { vendor:'Vendor', amount:100, billPhoto:'/api/expenses/photo/bill.jpg', paidAlready:true, paymentType:'UPI', personalPaymentProof:'/api/expenses/photo/pay.jpg' } });
  assert.equal(missing.status, 400);
  assert.match(missing.body.error, /account used/i);
  const cash = invoke('POST', '/api/expenses', { body: { vendor:'Vendor', amount:100, billPhoto:'/api/expenses/photo/bill.jpg', paidAlready:true, paymentType:'Cash', personalPaymentProof:'/api/expenses/photo/pay.jpg' } });
  assert.equal(cash.status, 200);
  assert.match(cash.body.expense.payments[0].account, /cash$/i);
});

test('payment accounts are scoped by claimant and accounting entity', () => {
  const claimantConfig = invoke('GET', '/api/expenses/config').body;
  assert.deepEqual(claimantConfig.personalAccounts, ['Arshpreet 1919','Arshpreet Cash']);
  assert.deepEqual(claimantConfig.accountsByNature.SANKI, ['Axis Bank 3448','Tiana 0425','Tiana Traders IndusInd 0437','Prashant Axis 3645','IndusInd Bank 8181','Counter Cash','Gagan Sir Cash','Prashant Cash']);
  assert.deepEqual(claimantConfig.accountsByNature.SAMAST, ['IndusInd Bank 7883','ICICI Bank 0993','Kirti Nagar Cash']);
  assert.deepEqual(claimantConfig.accountsByNature.PERSONAL, ['Arshpreet 1919','Arshpreet Cash']);
  assert.ok(!claimantConfig.accounts.includes('Federal Bank 7328'));
  const blocked = invoke('POST', '/api/expenses', { body:{vendor:'Scoped Vendor',amount:100,billPhoto:'/api/expenses/photo/scoped.jpg',paidAlready:true,paymentType:'UPI',personalAccount:'Shivam 4807',personalPaymentProof:'/api/expenses/photo/scoped-pay.jpg'} });
  assert.equal(blocked.status, 400);
  const ownerConfig=invoke('GET','/api/expenses/config',{role:'owner'}).body;assert.ok(ownerConfig.payingAccountsByNature.PERSONAL.includes('Prashant Axis 3645'),'Owner can record a PERSONAL expense actually paid by SANKI');
  const adminConfig=invoke('GET','/api/expenses/config',{role:'admin'}).body;assert.equal(adminConfig.payingAccountsByNature.PERSONAL.includes('Prashant Axis 3645'),false,'Admin cannot see or post owner-private expenses');
  assert.ok(adminConfig.payingAccountsByNature.SANKI.includes('IndusInd Bank 8181'));
  assert.equal(adminConfig.payingAccountsByNature.SAMAST.includes('ICICI Bank 0992'),false);
  assert.equal(adminConfig.ledgerAccountsByNature.SAMAST.includes('ICICI Bank 0992'),false);
  assert.equal(invoke('GET','/api/expenses/account-ledger',{role:'admin',query:{nature:'SAMAST',account:'ICICI Bank 0992'}}).status,403);
  assert.equal(invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SAMAST',account:'ICICI Bank 0992'}}).status,200);
  assert.deepEqual(adminConfig.claimantPaymentAccountsByUser.arshpreet,['Arshpreet 1919','Arshpreet Cash']);
  assert.deepEqual(claimantConfig.claimantPaymentAccountsByUser,{});
});

test('per-user PERSONAL accounting switch grants and revokes the complete private book', () => {
  const denied = invoke('GET','/api/expenses/config',{role:'admin',username:'prashant'}).body;
  assert.equal(denied.approvalNatures.includes('PERSONAL'), false);
  assert.deepEqual(denied.ledgerAccountsByNature.PERSONAL, []);
  assert.equal(invoke('GET','/api/expenses/account-ledger',{role:'admin',username:'prashant',query:{nature:'PERSONAL',account:'ICICI Bank 0992'}}).status,403);

  const permissions={personalAccounting:true};
  const granted = invoke('GET','/api/expenses/config',{role:'admin',username:'prashant',permissions}).body;
  assert.ok(granted.approvalNatures.includes('PERSONAL'));
  assert.ok(granted.natures.includes('PERSONAL'));
  const completePersonalBook=['IndusInd Bank 7883','ICICI Bank 0993','ICICI Bank 0992','Gagan Personal Cash','Namita 5464','Namita Cash'];
  for(const account of completePersonalBook){
    assert.ok(granted.accountsByNature.PERSONAL.includes(account),account+' missing from PERSONAL expense accounts');
    assert.ok(granted.ledgerAccountsByNature.PERSONAL.includes(account),account+' missing from PERSONAL ledgers');
    assert.ok(granted.transferAccountsByNature.PERSONAL.includes(account),account+' missing from PERSONAL transfers');
  }
  assert.equal(granted.reconciliationAccountsByNature.PERSONAL.includes('IndusInd Bank 7883'),false,'the physical 7883 statement is reconciled once under SAMAST');
  assert.equal(granted.reconciliationNatureByAccount['IndusInd Bank 7883'],'SAMAST','the PERSONAL ledger routes authorized users to the shared physical statement');
  assert.deepEqual(invoke('GET','/api/expenses/config',{role:'claimant',username:'shivam'}).body.reconciliationNatureByAccount,{},'claimants must not receive a shared-bank reconciliation route');
  for(const account of ['ICICI Bank 0993','ICICI Bank 0992','Namita 5464'])assert.ok(granted.reconciliationAccountsByNature.PERSONAL.includes(account),account+' missing from PERSONAL reconciliation');
  for(const account of ['IndusInd Bank 7883','ICICI Bank 0993','ICICI Bank 0992','Gagan Personal Cash','Namita 5464','Namita Cash'])assert.ok(granted.payingAccountsByNature.PERSONAL.includes(account),account+' missing from PERSONAL payment choices');
  const allCompanyAccounts=[].concat(...Object.values(granted.accountsByNature));
  for(const nature of ['SANKI','SAMAST','PERSONAL'])for(const account of allCompanyAccounts){
    assert.ok(granted.payingAccountsByNature[nature].includes(account),account+' missing from '+nature+' actual-paying-account choices');
    assert.ok(granted.vendorPaymentAccountsByNature[nature].includes(account),account+' missing from '+nature+' vendor-payment choices');
  }
  for(const account of granted.accountsByNature.SAMAST)assert.ok(granted.transferAccountsByNature.SAMAST.includes(account),account+' missing from SAMAST transfer choices');
  assert.equal(granted.canManagePersonalAccounting,true);
  assert.equal(invoke('GET','/api/expenses/account-ledger',{role:'admin',username:'prashant',permissions,query:{nature:'PERSONAL',account:'ICICI Bank 0992'}}).status,200);
  const businessBalances=invoke('GET','/api/expenses/balances',{role:'admin',username:'prashant',permissions,query:{nature:'SANKI'}}).body.accounts.map(x=>x.name);
  const personalBalances=invoke('GET','/api/expenses/balances',{role:'admin',username:'prashant',permissions,query:{nature:'PERSONAL'}}).body.accounts.map(x=>x.name);
  assert.equal(businessBalances.includes('ICICI Bank 0992'),false,'private 0992 must not leak into Business Ledgers');
  for(const account of completePersonalBook)assert.ok(personalBalances.includes(account),account+' missing from Personal Ledgers');
  for(const account of ['Arshpreet 1919','IndusInd Bank 8181','Pradeep 8606','Pradeep Cash','Prashant Axis 3645','Shivam 4807','Shivam Cash'])assert.equal(personalBalances.includes(account),false,account+' must not appear in Personal Ledgers');
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/id="businessLedgersTab">Business Ledgers/);
  assert.match(html,/id="personalLedgersTab">Personal Ledgers/);
  assert.match(html,/personalAllowed=!!cfg\.canManagePersonalAccounting/);
  assert.match(html,/Move money between any accounts/);
  assert.match(html,/cfg\.isOwner\|\|cfg\.canManagePersonalAccounting/);
  const missingReason=invoke('POST','/api/expenses/transfers',{role:'admin',username:'prashant',permissions,body:{fromNature:'PERSONAL',fromAccount:'Gagan Personal Cash',toNature:'SAMAST',toAccount:'Kirti Nagar Cash',classification:'inter_entity_loan',amount:25,date:'2099-12-01',proof:'/api/expenses/photo/full-access-transfer.jpg'}});
  assert.equal(missingReason.status,400);assert.match(missingReason.body.error,/why this transfer/i);
  const moved=invoke('POST','/api/expenses/transfers',{role:'admin',username:'prashant',permissions,body:{fromNature:'PERSONAL',fromAccount:'Gagan Personal Cash',toNature:'SAMAST',toAccount:'Kirti Nagar Cash',classification:'inter_entity_loan',amount:25,date:'2099-12-01',note:'Temporary funding for Samast operations',proof:'/api/expenses/photo/full-access-transfer.jpg'}});
  assert.equal(moved.status,200,JSON.stringify(moved.body));
});

test('Prashant records Ashpreet’s proven personal vendor payment without debiting 8181, then reimburses from 8181 once',()=>{
  const created=invoke('POST','/api/expenses',{body:{nature:'SANKI',vendor:'Ashpreet Vendor',amount:613,billPhoto:'/api/expenses/photo/ashpreet-bill.jpg',qrPhoto:'/api/expenses/photo/ashpreet-qr.jpg',paymentType:'UPI'}});
  assert.equal(created.status,200);const id=created.body.expense.id;
  invoke('POST','/api/expenses/:id',{params:{id},body:{ledger:'FOOD EXPENSE'},role:'owner'});
  assert.equal(invoke('POST','/api/expenses/:id/approve',{params:{id},role:'admin'}).status,200);
  const missingProof=invoke('POST','/api/expenses/:id/claimant-pay',{params:{id},role:'admin',body:{account:'Arshpreet 1919',amount:613}});
  assert.equal(missingProof.status,400);
  const wrongAccount=invoke('POST','/api/expenses/:id/claimant-pay',{params:{id},role:'admin',body:{account:'IndusInd Bank 8181',amount:613,paymentProof:'/api/expenses/photo/ashpreet-pay.jpg'}});
  assert.equal(wrongAccount.status,400);
  const recorded=invoke('POST','/api/expenses/:id/claimant-pay',{params:{id},role:'admin',body:{account:'Arshpreet 1919',amount:613,paymentProof:'/api/expenses/photo/ashpreet-pay.jpg',date:'2026-09-18'}});
  assert.equal(recorded.status,200);assert.equal(recorded.body.expense.status,'paid');assert.equal(recorded.body.expense.reimbursementStatus,'pending');
  assert.equal(recorded.body.expense.payments[0].personalFunds,true);assert.equal(recorded.body.expense.payments[0].paidBy,'arshpreet');assert.equal(recorded.body.expense.payments[0].recordedBy,'prashant');
  assert.equal(invoke('POST','/api/expenses/:id/claimant-pay',{params:{id},role:'admin',body:{account:'Arshpreet 1919',amount:613,paymentProof:'/api/expenses/photo/ashpreet-pay.jpg'}}).status,409);
  const before=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'IndusInd Bank 8181'}}).body;
  assert.equal(before.entries.some(x=>x.id===id+'/PAY-001'),false);
  const claimant=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Arshpreet 1919'}}).body;
  assert.equal(claimant.entries.find(x=>x.id===id+'/PAY-001').debit,613);
  const reimbursed=invoke('POST','/api/expenses/:id/reimburse',{params:{id},role:'admin',body:{account:'IndusInd Bank 8181',amount:613,paymentProof:'/api/expenses/photo/ashpreet-reimburse.jpg'}});
  assert.equal(reimbursed.status,200);assert.equal(reimbursed.body.expense.reimbursementStatus,'reimbursed');
  const after=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'IndusInd Bank 8181'}}).body;
  assert.equal(after.entries.find(x=>x.id===id+'/REIM-001').debit,613);
});

test('Prashant can record an initially company-payable SAMAST expense as paid by Ashpreet 1919',()=>{
  const created=invoke('POST','/api/expenses',{body:{nature:'SAMAST',vendor:'Harjeet singh',amount:700,billPhoto:'/api/expenses/photo/cctv-bill.jpg',qrPhoto:'/api/expenses/photo/cctv-qr.jpg',paymentType:'UPI'}});
  assert.equal(created.status,200);const id=created.body.expense.id;
  invoke('POST','/api/expenses/:id',{params:{id},body:{ledger:'REPAIR & MAINTANCE'},role:'owner'});
  assert.equal(invoke('POST','/api/expenses/:id/approve',{params:{id},role:'admin'}).status,200);
  const config=invoke('GET','/api/expenses/config',{role:'admin'}).body;
  assert.deepEqual(config.claimantPaymentAccountsByUser.arshpreet,['Arshpreet 1919','Arshpreet Cash']);
  const paid=invoke('POST','/api/expenses/:id/claimant-pay',{params:{id},role:'admin',body:{account:'Arshpreet 1919',amount:700,paymentProof:'/api/expenses/photo/cctv-payment.jpg',date:'2026-09-18'}});
  assert.equal(paid.status,200);assert.equal(paid.body.expense.reimbursementStatus,'pending');
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SAMAST',account:'Arshpreet 1919'}}).body;
  assert.equal(ledger.entries.find(x=>x.id===id+'/PAY-001').debit,700);
  const html=fs.readFileSync(path.join(__dirname,'../public/expenses.html'),'utf8');
  assert.match(html,/id="payClaimantSwitch"/);assert.match(html,/openClaimantPay\(id\)/);
});

test('Ashpreet-only payment route does not grant Prashant other claimant accounts',()=>{
  const created=invoke('POST','/api/expenses',{role:'owner',body:{nature:'SANKI',ledger:'FOOD EXPENSE',vendor:'Other claimant',amount:45,billPhoto:'/api/expenses/photo/other-bill.jpg',qrPhoto:'/api/expenses/photo/other-qr.jpg',paymentType:'UPI'}});
  const id=created.body.expense.id;
  invoke('POST','/api/expenses/:id/approve',{params:{id},role:'owner'});
  const denied=invoke('POST','/api/expenses/:id/claimant-pay',{params:{id},role:'admin',body:{account:'Arshpreet 1919',amount:45,paymentProof:'/api/expenses/photo/other-proof.jpg'}});
  assert.equal(denied.status,403);
  const html=fs.readFileSync(path.join(__dirname,'../public/expenses.html'),'utf8');
  assert.match(html,/Record Ashpreet-paid/);assert.match(html,/openClaimantPay/);assert.match(html,/reimbursement is now due/);
});

test('Prashant can record a separate Ashpreet vendor bill directly from assigned 8181',()=>{
  const made=invoke('POST','/api/expenses',{body:{nature:'SANKI',vendor:'Ashpreet Bank Vendor',amount:75,billPhoto:'/api/expenses/photo/ashpreet-bank-bill.jpg',qrPhoto:'/api/expenses/photo/ashpreet-bank-qr.jpg',paymentType:'UPI'}});
  const id=made.body.expense.id;
  invoke('POST','/api/expenses/:id',{params:{id},body:{ledger:'FOOD EXPENSE'},role:'owner'});
  invoke('POST','/api/expenses/:id/approve',{params:{id},role:'admin'});
  const paid=invoke('POST','/api/expenses/vendor-payments/batch',{role:'admin',body:{expenseIds:[id],account:'IndusInd Bank 8181',amount:75,paymentProof:'/api/expenses/photo/ashpreet-bank-pay.jpg',reconciliationOverrideReason:'Approved urgent payment with matching bank proof'}});
  assert.equal(paid.status,200);assert.equal(paid.body.expenses[0].paidAlready,false);
  assert.equal(paid.body.expenses[0].payments.at(-1).account,'IndusInd Bank 8181');
  assert.equal(paid.body.expenses[0].reimbursementStatus,'not_applicable');
});

test('Owner and Admin can record a partial business vendor payment from an existing claimant account',()=>{
  const made=invoke('POST','/api/expenses',{role:'owner',body:{nature:'SANKI',ledger:'FOOD EXPENSE',vendor:'Claimant Part Pay Vendor',amount:1000,billPhoto:'/api/expenses/photo/claimant-part-bill.jpg',qrPhoto:'/api/expenses/photo/claimant-part-qr.jpg',paymentType:'UPI'}});
  assert.equal(made.status,200,JSON.stringify(made.body));
  const id=made.body.expense.id;
  invoke('POST','/api/expenses/:id',{params:{id},body:{ledger:'FOOD EXPENSE'},role:'owner'});
  invoke('POST','/api/expenses/:id/approve',{params:{id},role:'owner'});
  const ownerConfig=invoke('GET','/api/expenses/config',{role:'owner'}).body;
  assert.ok(ownerConfig.vendorPaymentAccountsByNature.SANKI.includes('Arshpreet 1919'));
  assert.equal(ownerConfig.claimantAccountOwners['Arshpreet 1919'],'arshpreet');
  const adminConfig=invoke('GET','/api/expenses/config',{role:'admin'}).body;
  assert.ok(adminConfig.vendorPaymentAccountsByNature.SANKI.includes('Arshpreet 1919'));
  assert.ok(adminConfig.vendorPaymentAccountsByNature.SANKI.includes('Arshpreet Cash'));
  assert.ok(adminConfig.vendorPaymentAccountsByNature.SANKI.includes('Shivam 4807'));
  assert.ok(adminConfig.vendorPaymentAccountsByNature.SANKI.includes('Shivam Cash'));
  assert.ok(adminConfig.vendorPaymentAccountsByNature.SANKI.includes('Pradeep 8606'));
  assert.ok(adminConfig.vendorPaymentAccountsByNature.SANKI.includes('Pradeep Cash'));
  assert.equal(adminConfig.vendorPaymentAccountsByNature.SANKI.includes('Namita 5464'),false,'personal claimant accounts do not leak into a business payment picker');
  assert.equal(adminConfig.claimantAccountOwners['Arshpreet 1919'],'arshpreet');
  const paid=invoke('POST','/api/expenses/vendor-payments/batch',{role:'owner',body:{expenseIds:[id],account:'Arshpreet 1919',amount:400,paymentProof:'/api/expenses/photo/claimant-part-pay.jpg',date:'2026-09-30'}});
  assert.equal(paid.status,200,JSON.stringify(paid.body));
  const expense=paid.body.expenses[0],payment=expense.payments.at(-1);
  assert.equal(expense.status,'partially_paid');assert.equal(expense.paidAmount,400);assert.equal(expense.personalPaidAmount,400);assert.equal(expense.reimbursementStatus,'pending');assert.equal(expense.fundedBy,'mixed');
  assert.equal(payment.account,'Arshpreet 1919');assert.equal(payment.personalFunds,true);assert.equal(payment.paidBy,'arshpreet');assert.equal(payment.recordedBy,'owner-user');
  const reimbursements=invoke('GET','/api/expenses/reimbursements',{role:'owner',query:{nature:'SANKI'}}).body;
  assert.ok(reimbursements.reimbursements.some(x=>x.id===id&&x.closingBalance===400&&x.reimbursementClaimant==='arshpreet'));
  const second=invoke('POST','/api/expenses/vendor-payments/batch',{role:'owner',body:{expenseIds:[id],account:'Counter Cash',amount:600,paymentProof:'/api/expenses/photo/company-balance-pay.jpg',date:'2026-09-30'}});
  assert.equal(second.status,200,JSON.stringify(second.body));assert.equal(second.body.expenses[0].status,'paid');assert.equal(second.body.expenses[0].personalPaidAmount,400);
});

test('Owner can select every registered claimant account for a PERSONAL vendor payment',()=>{
  const ownerConfig=invoke('GET','/api/expenses/config',{role:'owner'}).body;
  for(const account of ['Arshpreet 1919','Arshpreet Cash','Shivam 4807','Shivam Cash','Pradeep 8606','Pradeep Cash'])assert.ok(ownerConfig.vendorPaymentAccountsByNature.PERSONAL.includes(account),account+' missing from PERSONAL vendor payment accounts');
  assert.equal(ownerConfig.claimantAccountOwners['Shivam 4807'],'shivam');
  const adminConfig=invoke('GET','/api/expenses/config',{role:'admin'}).body;
  assert.equal(adminConfig.vendorPaymentAccountsByNature.PERSONAL.includes('Shivam 4807'),false,'claimant accounts remain Owner-only in this picker');
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/paid personally by/);assert.match(html,/payAcct'\)\.addEventListener\('change'/);assert.match(html,/cash\/i\.test\(this\.value\)\?'Cash':'UPI'/);
});

test('Admin claimant-account vendor payment creates the correct reimbursement without a company-bank debit',()=>{
  const made=invoke('POST','/api/expenses',{role:'owner',body:{nature:'SANKI',ledger:'FOOD EXPENSE',vendor:'Admin Claimant Pay Vendor',amount:325,billPhoto:'/api/expenses/photo/admin-claimant-bill.jpg',qrPhoto:'/api/expenses/photo/admin-claimant-qr.jpg',paymentType:'UPI'}});
  assert.equal(made.status,200,JSON.stringify(made.body));
  const id=made.body.expense.id;
  invoke('POST','/api/expenses/:id/approve',{params:{id},role:'owner'});
  const paid=invoke('POST','/api/expenses/vendor-payments/batch',{role:'admin',body:{expenseIds:[id],account:'Shivam Cash',amount:325,paymentType:'UPI',paymentProof:'/api/expenses/photo/admin-claimant-pay.jpg',date:'2026-10-16'}});
  assert.equal(paid.status,200,JSON.stringify(paid.body));
  const expense=paid.body.expenses[0],payment=expense.payments.at(-1);
  assert.equal(expense.status,'paid');assert.equal(expense.personalPaidAmount,325);assert.equal(expense.reimbursementStatus,'pending');
  assert.equal(payment.account,'Shivam Cash');assert.equal(payment.paymentType,'Cash');assert.equal(payment.personalFunds,true);assert.equal(payment.paidBy,'shivam');assert.equal(payment.recordedBy,'prashant');
  const reimbursements=invoke('GET','/api/expenses/reimbursements',{role:'admin',query:{nature:'SANKI'}}).body;
  assert.ok(reimbursements.reimbursements.some(x=>x.id===id&&x.closingBalance===325&&x.reimbursementClaimant==='shivam'));
});

test('non-reimbursable personal expenses never appear as owner reimbursement liabilities',()=>{
  const reimbursements=invoke('GET','/api/expenses/reimbursements',{role:'owner',query:{}});
  assert.equal(reimbursements.status,200);
  assert.ok(!reimbursements.body.reimbursements.some(x=>x.id==='EX-PERSONAL-HARYANA'));
  assert.ok(reimbursements.body.reimbursements.every(x=>['pending','partially_reimbursed','reimbursed'].includes(x.reimbursementStatus)));
});

test('claimant ledgers remain visible under both SANKI and SAMAST with zero activity', () => {
  for (const nature of ['SANKI','SAMAST']) {
    const balances=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature}});
    assert.equal(balances.status,200);
    for (const account of ['Arshpreet 1919','Shivam 4807','Pradeep 8606']) {
      assert.ok(balances.body.accounts.some(x=>x.name===account),`${account} missing from ${nature}`);
    }
  }
});

test('installments support partial payments and prevent overpayment', () => {
  const created = invoke('POST', '/api/expenses', { body: {
    ledger: 'Furniture Expense-A3', vendor: 'Carpenter', amount: 10000, isInstallment: true, requestedAmount: 1000,
    billPhoto: '/api/expenses/photo/bill.jpg', paymentType: 'Cash'
  } });
  invoke('POST', '/api/expenses/:id', { params: { id: created.body.expense.id }, body: { ledger: 'Furniture Expense-A3' }, role: 'owner' });
  invoke('POST', '/api/expenses/:id/approve', { params: { id: created.body.expense.id }, role: 'accounting' });
  const partial = invoke('POST', '/api/expenses/:id/pay', { params: { id: created.body.expense.id }, body: { amount: 1000, account: 'Counter Cash', paymentProof: '/api/expenses/photo/pay.jpg' }, role: 'admin' });
  assert.equal(partial.body.expense.status, 'partially_paid');
  const payables = invoke('GET', '/api/expenses/pending-payments', { query: { bucket:'partial' }, role:'owner' }).body;
  const payable = payables.expenses.find(e => e.id === created.body.expense.id);
  assert.equal(payable.balanceDue, 9000);
  const over = invoke('POST', '/api/expenses/:id/pay', { params: { id: created.body.expense.id }, body: { amount: 10000, account: 'Counter Cash', paymentProof: '/api/expenses/photo/pay2.jpg' }, role: 'admin' });
  assert.equal(over.status, 400);
  assert.match(over.body.error, /cannot exceed/i);
  const final = invoke('POST', '/api/expenses/:id/pay', { params: { id: created.body.expense.id }, body: { amount: 9000, account: 'Counter Cash', paymentProof: '/api/expenses/photo/pay3.jpg' }, role: 'admin' });
  assert.equal(final.body.expense.status, 'paid');
  assert.equal(final.body.expense.payments.length, 2);
});

test('approved expenses for the same vendor can be paid together with one proof', () => {
  function approved(vendor, amount, date) {
    const made=historicalClaim({body:{date,vendor,amount,billPhoto:'/api/expenses/photo/bill.jpg',qrPhoto:'/api/expenses/photo/qr.jpg',paymentType:'UPI'}});
    invoke('POST','/api/expenses/:id',{params:{id:made.body.expense.id},body:{ledger:'FLOWERS'},role:'owner'});
    invoke('POST','/api/expenses/:id/approve',{params:{id:made.body.expense.id},role:'owner'});
    return made.body.expense.id;
  }
  const first=approved('Daily Flowers',500,'2026-08-20'), second=approved('Daily  Flowers.',500,'2026-08-21');
  const candidates=invoke('GET','/api/expenses/:id/payment-candidates',{params:{id:second},role:'owner'});
  assert.ok(candidates.body.expenses.some(x=>x.id===first&&x.balanceDue===500));
  const paid=invoke('POST','/api/expenses/batch-pay',{role:'owner',body:{expenseIds:[first,second],account:'Counter Cash',paymentProof:'/api/expenses/photo/combined.jpg',date:'2026-08-22'}});
  assert.equal(paid.body.total,1000); assert.equal(paid.body.expenses.every(x=>x.status==='paid'),true);
  assert.equal(paid.body.expenses[0].payments.at(-1).batchPaymentId,paid.body.expenses[1].payments.at(-1).batchPaymentId);
});

test('consolidated vendor payment consumes available advance before creating the bank outflow', () => {
  function approved(amount,date) {
    const made=historicalClaim({body:{date,vendor:'Vendor Credit Test',amount,billPhoto:'/api/expenses/photo/credit-bill.jpg',qrPhoto:'/api/expenses/photo/credit-qr.jpg',paymentType:'UPI'}});
    invoke('POST','/api/expenses/:id',{params:{id:made.body.expense.id},body:{ledger:'FLOWERS'},role:'owner'});
    invoke('POST','/api/expenses/:id/approve',{params:{id:made.body.expense.id},role:'owner'});
    return made.body.expense.id;
  }
  const older=approved(400,'2026-09-01'),newer=approved(300,'2026-09-02');
  const expenseStorePath=path.join(path.dirname(process.env.DATA_PATH),'expenses.json');
  const store=JSON.parse(fs.readFileSync(expenseStorePath,'utf8'));store.vendorAdvances=store.vendorAdvances||[];
  store.vendorAdvances.push({id:'VADV-CREDIT-TEST',nature:'SANKI',vendor:'Vendor Credit Test',date:'2026-08-31',amount:18,remainingAmount:18,applications:[]});
  fs.writeFileSync(expenseStorePath,JSON.stringify(store));
  const candidates=invoke('GET','/api/expenses/:id/payment-candidates',{params:{id:newer},role:'owner'});
  assert.equal(candidates.body.availableVendorCredit,18);assert.equal(candidates.body.vendorAdvances[0].id,'VADV-CREDIT-TEST');
  const paid=invoke('POST','/api/expenses/batch-pay',{role:'owner',body:{expenseIds:[newer,older],amount:682,applyVendorCredit:true,account:'Counter Cash',paymentProof:'/api/expenses/photo/net-payment.jpg',date:'2026-09-03'}});
  assert.equal(paid.status,200);assert.equal(paid.body.combinedOutstanding,700);assert.equal(paid.body.vendorCreditApplied,18);assert.equal(paid.body.total,682);
  assert.equal(paid.body.expenses.every(x=>x.status==='paid'),true);
  assert.equal(paid.body.allocations.reduce((sum,x)=>sum+x.amount,0),682);assert.equal(paid.body.vendorCreditAllocations.reduce((sum,x)=>sum+x.amount,0),18);
  const saved=JSON.parse(fs.readFileSync(expenseStorePath,'utf8')),advance=saved.vendorAdvances.find(x=>x.id==='VADV-CREDIT-TEST');
  assert.equal(advance.remainingAmount,0);assert.equal(advance.applications.reduce((sum,x)=>sum+x.amount,0),18);
  const selected=[saved.expenses[older],saved.expenses[newer]];
  assert.equal(selected.reduce((sum,e)=>sum+(e.payments||[]).reduce((n,p)=>n+p.amount,0),0),682);
  assert.equal(selected.reduce((sum,e)=>sum+(e.vendorAdvanceApplications||[]).reduce((n,a)=>n+a.amount,0),0),18);
  assert.ok(saved.auditLog.some(x=>x.action==='VENDOR_ADVANCE_APPLIED'&&x.paymentId==='VADV-CREDIT-TEST'));
});

test('secondary money flows preserve multiple proofs without duplicating the transaction',()=>{
  const proofs=['/api/expenses/photo/part-2000.jpg','/api/expenses/photo/part-8000.jpg'];
  const made=invoke('POST','/api/expenses/transfers',{role:'owner',body:{fromNature:'SANKI',toNature:'SANKI',fromAccount:'Counter Cash',toAccount:'Axis Bank 3448',amount:10000,date:'2026-08-27',note:'Counter cash deposited into bank',proofs}});
  assert.equal(made.status,200);assert.equal(made.body.transfer.amount,10000);assert.deepEqual(made.body.transfer.proofs,proofs);assert.equal(made.body.transfer.proof,proofs[0]);
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  ['receiveProof','rc_proof','srf_proof','tr_proof'].forEach(id=>assert.match(html,new RegExp('id="'+id+'"[^>]*multiple')));
  assert.match(html,/<details class="card"><summary><h3[^>]*>Record Customer Against the Sale<\/h3><\/summary>/);
  assert.doesNotMatch(html,/Record customer refund against a sale/);
});

test('Owner can record a transfer through an intermediary without creating an intermediary balance',()=>{
  const made=invoke('POST','/api/expenses/transfers',{role:'owner',body:{fromNature:'PERSONAL',toNature:'PERSONAL',fromAccount:'IndusInd Bank 7883',toAccount:'Namita 5464',amount:15000,date:'2026-09-12',routedThroughIntermediary:true,intermediary:'Jatin',note:'Jatin forwarded the payment to Namita',proof:'/api/expenses/photo/jatin-namita.jpg'}});
  assert.equal(made.status,200,JSON.stringify(made.body));assert.equal(made.body.transfer.intermediary,'Jatin');assert.equal(made.body.transfer.routedThroughIntermediary,true);assert.equal(made.body.transfer.fromAccount,'IndusInd Bank 7883');assert.equal(made.body.transfer.toAccount,'Namita 5464');
  const missing=invoke('POST','/api/expenses/transfers',{role:'owner',body:{fromNature:'PERSONAL',toNature:'PERSONAL',fromAccount:'IndusInd Bank 7883',toAccount:'Namita 5464',amount:1,date:'2026-09-12',routedThroughIntermediary:true,proof:'/api/expenses/photo/missing-name.jpg'}});assert.equal(missing.status,400);
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/Paid through an intermediary/);assert.match(html,/View intermediary details/);assert.match(html,/Final recipient account/);
});

test('Prashant can record internal transfers involving all four reconciled business accounts and Services',()=>{
  const config=invoke('GET','/api/expenses/config',{role:'admin'}).body;
  for(const account of ['Axis Bank 3448','Tiana 0425','Counter Cash','Prashant Axis 3645','IndusInd Bank 8181','Arshpreet 1919','Services'])assert.ok(config.transferAccountsByNature.SANKI.includes(account),account);
  assert.deepEqual(config.transferAccountsByNature.SAMAST,[]);assert.deepEqual(config.transferAccountsByNature.PERSONAL,[]);
  const allowed=invoke('POST','/api/expenses/transfers',{role:'admin',body:{fromNature:'SANKI',toNature:'SANKI',fromAccount:'Axis Bank 3448',toAccount:'Prashant Axis 3645',classification:'internal_transfer',amount:1000,date:'2026-09-10',note:'Operational account funding',proof:'/api/expenses/photo/prashant-transfer.jpg'}});
  assert.equal(allowed.status,200,JSON.stringify(allowed.body));assert.equal(allowed.body.transfer.createdBy,'prashant');
  const arshpreet=invoke('POST','/api/expenses/transfers',{role:'admin',body:{fromNature:'SANKI',toNature:'SANKI',fromAccount:'Axis Bank 3448',toAccount:'Arshpreet 1919',classification:'internal_transfer',amount:613,date:'2026-09-18',note:'Claimant account funding',proof:'/api/expenses/photo/arshpreet-transfer.jpg'}});assert.equal(arshpreet.status,200,JSON.stringify(arshpreet.body));
  const indus=invoke('POST','/api/expenses/transfers',{role:'admin',body:{fromNature:'SANKI',toNature:'SANKI',fromAccount:'Axis Bank 3448',toAccount:'IndusInd Bank 8181',classification:'internal_transfer',amount:720,date:'2026-09-18',note:'Move funds to 8181',proof:'/api/expenses/photo/8181-transfer.jpg'}});assert.equal(indus.status,200,JSON.stringify(indus.body));
  const reverse=invoke('POST','/api/expenses/transfers',{role:'admin',body:{fromNature:'SANKI',toNature:'SANKI',fromAccount:'Prashant Axis 3645',toAccount:'Axis Bank 3448',classification:'internal_transfer',amount:1000,date:'2026-09-10',note:'Return funds to Axis 3448',proof:'/api/expenses/photo/reverse.jpg'}});assert.equal(reverse.status,200);
  const toCash=invoke('POST','/api/expenses/transfers',{role:'admin',body:{fromNature:'SANKI',toNature:'SANKI',fromAccount:'Axis Bank 3448',toAccount:'Counter Cash',classification:'internal_transfer',amount:1000,date:'2026-09-10',note:'Cash counter replenishment',proof:'/api/expenses/photo/to-cash.jpg'}});assert.equal(toCash.status,200,JSON.stringify(toCash.body));
  const fromCash=invoke('POST','/api/expenses/transfers',{role:'admin',body:{fromNature:'SANKI',toNature:'SANKI',fromAccount:'Counter Cash',toAccount:'Axis Bank 3448',classification:'internal_transfer',amount:1000,date:'2026-09-10',note:'Deposit counter cash into Axis 3448',proof:'/api/expenses/photo/from-cash.jpg'}});assert.equal(fromCash.status,200,JSON.stringify(fromCash.body));
  const to8181=invoke('POST','/api/expenses/transfers',{role:'admin',body:{fromNature:'SANKI',toNature:'SANKI',fromAccount:'Prashant Axis 3645',toAccount:'IndusInd Bank 8181',classification:'internal_transfer',amount:1500,date:'2026-10-01',note:'Fund IndusInd 8181',proof:'/api/expenses/photo/3645-to-8181.jpg'}});assert.equal(to8181.status,200,JSON.stringify(to8181.body));
  const to3645=invoke('POST','/api/expenses/transfers',{role:'admin',body:{fromNature:'SANKI',toNature:'SANKI',fromAccount:'IndusInd Bank 8181',toAccount:'Prashant Axis 3645',classification:'internal_transfer',amount:900,date:'2026-10-01',note:'Fund Prashant Axis 3645',proof:'/api/expenses/photo/8181-to-3645.jpg'}});assert.equal(to3645.status,200,JSON.stringify(to3645.body));
  const other=invoke('POST','/api/expenses/transfers',{role:'admin',body:{fromNature:'SANKI',toNature:'SANKI',fromAccount:'Counter Cash',toAccount:'IndusInd Bank 8181',classification:'internal_transfer',amount:1000,date:'2026-09-10',note:'Deposit counter cash into IndusInd 8181',proof:'/api/expenses/photo/other.jpg'}});assert.equal(other.status,200);
  for(const fromAccount of ['Axis Bank 3448','Tiana 0425','Prashant Axis 3645','IndusInd Bank 8181']){
    const made=invoke('POST','/api/expenses/transfers',{role:'admin',body:{fromNature:'SANKI',toNature:'SANKI',fromAccount,toAccount:'Arshpreet 1919',classification:'internal_transfer',amount:1061,date:'2098-10-07',note:'For Expense',proof:'/api/expenses/photo/transfer.jpg'}});
    assert.equal(made.status,200,JSON.stringify(made.body));
    for(const [account,side] of [[fromAccount,'debit'],['Arshpreet 1919','credit']]){
      const entries=invoke('GET','/api/expenses/account-ledger',{role:'admin',query:{nature:'SANKI',account,from:'2098-10-07',to:'2098-10-07'}}).body.entries.filter(x=>x.id===made.body.transfer.id);
      assert.equal(entries.length,1);assert.equal(entries[0][side],1061);
    }
  }
  const base={fromNature:'SANKI',toNature:'SANKI',fromAccount:'IndusInd Bank 8181',toAccount:'Arshpreet 1919',classification:'internal_transfer',amount:1061,date:'2098-10-07',note:'For Expense',proof:'/api/expenses/photo/transfer.jpg'};
  assert.equal(invoke('POST','/api/expenses/transfers',{role:'claimant',username:'prashant',body:base}).status,403);
  assert.equal(invoke('POST','/api/expenses/transfers',{role:'admin',body:{...base,toAccount:'Services'}}).status,200);
  assert.equal(invoke('POST','/api/expenses/transfers',{role:'admin',body:{...base,toNature:'PERSONAL',toAccount:'Namita 5464'}}).status,403);
  assert.equal(invoke('POST','/api/expenses/transfers',{role:'admin',body:{...base,classification:'owner_withdrawal'}}).status,403);
  assert.equal(invoke('POST','/api/expenses/transfers',{role:'admin',body:{...base,proof:''}}).status,400);
  assert.equal(invoke('POST','/api/expenses/transfers',{role:'admin',body:{...base,fromAccount:'Counter Cash'}}).status,403);
});

test('Prashant can reconcile transfers from the four managed accounts to 1919 exactly once',()=>{
  invoke('GET','/api/expenses/config',{role:'admin'});
  const expenseFile=path.join(tempDir,'expenses.json'),baseline=fs.readFileSync(expenseFile,'utf8'),date='2098-10-08';
  try{
    for(const [index,account] of ['Axis Bank 3448','Tiana 0425','Prashant Axis 3645','IndusInd Bank 8181'].entries()){
      const stored=JSON.parse(baseline),id='BRD-ADMIN-TO-1919-'+index;
      stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};
      stored.bankReconciliationDrafts[id]={id,account,nature:'SANKI',transactions:[{date,description:'Arshpreet expenses funding',reference:'INTERNAL-1919-'+index,debit:1061,credit:0,balance:-1061}],summary:{from:date,to:date,openingBalance:0,closingBalance:-1061,totalDebits:1061,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',createdAt:new Date().toISOString(),createdBy:'prashant'};
      fs.writeFileSync(expenseFile,JSON.stringify(stored));
      const blocked=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',username:'other-admin',body:{draftId:id,rowId:'bank-0',action:'create_internal_transfer',otherAccount:'Services',reason:'Restricted to Owner and Prashant'}});
      assert.equal(blocked.status,403);
      const saved=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',body:{draftId:id,rowId:'bank-0',action:'create_internal_transfer',otherAccount:'Arshpreet 1919',reason:'For Expense'}});
      assert.equal(saved.status,200,JSON.stringify(saved.body));assert.equal(saved.body.rows.find(x=>x.id==='bank-0').status,'resolved');
      const draft=JSON.parse(fs.readFileSync(expenseFile,'utf8')).bankReconciliationDrafts[id];
      retainFinalizedFixtureRows(draft);
      applyFinalizedInternalTransfers(draft,'prashant');applyFinalizedInternalTransfers(draft,'prashant');
      const entries=JSON.parse(fs.readFileSync(expenseFile,'utf8')).transfers.filter(x=>x.reconciliationDraft===id);
      assert.equal(entries.length,1);assert.equal(entries[0].fromAccount,account);assert.equal(entries[0].toAccount,'Arshpreet 1919');assert.equal(entries[0].amount,1061);assert.equal(entries[0].bankStatementEvidence,true);
    }
  }finally{fs.writeFileSync(expenseFile,baseline);}
});

test('money exchange posts equal bank and cash movements without recording income or expense',()=>{
  const missingReason=invoke('POST','/api/expenses/exchanges',{role:'owner',body:{nature:'SANKI',direction:'transfer_to_cash',bankAccount:'Axis Bank 3448',cashAccount:'Counter Cash',source:'SB Enterprises',amount:2500,date:'2099-05-01',proof:'/api/expenses/photo/exchange.jpg'}});
  assert.equal(missingReason.status,400);assert.match(missingReason.body.error,/reason for transfer/i);
  const made=invoke('POST','/api/expenses/exchanges',{role:'owner',body:{nature:'SANKI',direction:'transfer_to_cash',bankAccount:'Axis Bank 3448',cashAccount:'Counter Cash',source:'SB Enterprises',amount:2500,date:'2099-05-01',proof:'/api/expenses/photo/exchange.jpg',note:'Cash exchange'}});
  assert.equal(made.status,200,JSON.stringify(made.body));assert.equal(made.body.transfer.classification,'money_exchange');assert.equal(made.body.transfer.fromAccount,'Axis Bank 3448');assert.equal(made.body.transfer.toAccount,'Counter Cash');assert.equal(made.body.transfer.exchangeSource,'SB Enterprises');
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Counter Cash',from:'2099-05-01',to:'2099-05-01'}}).body,row=ledger.entries.find(x=>x.id===made.body.transfer.id);assert.equal(row.classification,'money_exchange');assert.equal(row.exchangeSource,'SB Enterprises');assert.equal(row.fromAccount,'Axis Bank 3448');assert.equal(row.toAccount,'Counter Cash');assert.equal(row.transferAmount,2500);assert.equal(row.by,'owner-user');
  const reverse=invoke('POST','/api/expenses/exchanges',{role:'owner',body:{nature:'SANKI',direction:'cash_to_transfer',bankAccount:'Axis Bank 3448',cashAccount:'Counter Cash',source:'SB Enterprises',amount:900,date:'2099-05-02',note:'Return exchanged cash to bank',proof:'/api/expenses/photo/exchange-2.jpg'}});assert.equal(reverse.status,200);assert.equal(reverse.body.transfer.fromAccount,'Counter Cash');assert.equal(reverse.body.transfer.toAccount,'Axis Bank 3448');
  const invalid=invoke('POST','/api/expenses/exchanges',{role:'owner',body:{nature:'SANKI',direction:'cash_to_transfer',bankAccount:'Axis Bank 3448',cashAccount:'Prashant Axis 3645',source:'SB Enterprises',amount:900,date:'2099-05-02',proof:'/proof.jpg'}});assert.equal(invalid.status,400);
  const denied=invoke('POST','/api/expenses/exchanges',{role:'admin',body:{nature:'SANKI',direction:'transfer_to_cash',bankAccount:'Axis Bank 3448',cashAccount:'Counter Cash',source:'SB Enterprises',amount:100,date:'2099-05-02',proof:'/proof.jpg'}});assert.equal(denied.status,403);
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/<option value="exchange">Exchange<\/option>/);assert.match(html,/SB Enterprises/);assert.match(html,/Transfer given → cash received/);assert.match(html,/Cash given → transfer received/);assert.match(html,/View exchange details/);assert.match(html,/Open full proof/);
});

test('money exchange records unequal received cash as an explicit historical-ledger adjustment and supports audited owner edits',()=>{
  const missingLedger=invoke('POST','/api/expenses/exchanges',{role:'owner',body:{nature:'SANKI',direction:'transfer_to_cash',bankAccount:'Axis Bank 3448',cashAccount:'Gagan Sir Cash',source:'SB Enterprises',amount:320000,receivedAmount:300000,date:'2099-06-01',note:'Receive cash against bank transfer',proof:'/api/expenses/photo/exchange-split.jpg'}});
  assert.equal(missingLedger.status,400);assert.match(missingLedger.body.error,/previous-balance ledger/i);
  const made=invoke('POST','/api/expenses/exchanges',{role:'owner',body:{nature:'SANKI',direction:'transfer_to_cash',bankAccount:'Axis Bank 3448',cashAccount:'Gagan Sir Cash',source:'SB Enterprises',amount:320000,receivedAmount:300000,adjustmentLedger:'SB Enterprises old balance',adjustmentNote:'Adjusted against pending historical hisaab',date:'2099-06-01',note:'Receive cash against bank transfer',proof:'/api/expenses/photo/exchange-split.jpg'}});
  assert.equal(made.status,200,JSON.stringify(made.body));assert.equal(made.body.transfer.adjustmentAmount,20000);
  const source=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448',from:'2099-06-01',to:'2099-06-01'}}).body.entries.find(x=>x.id===made.body.transfer.id);
  const destination=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Gagan Sir Cash',from:'2099-06-01',to:'2099-06-01'}}).body.entries.find(x=>x.id===made.body.transfer.id);
  assert.equal(source.debit,320000);assert.equal(source.credit,0);assert.equal(destination.credit,300000);assert.equal(destination.debit,0);assert.equal(destination.adjustmentAmount,20000);assert.equal(destination.adjustmentLedger,'SB Enterprises old balance');
  const denied=invoke('PATCH','/api/expenses/exchanges/:id',{role:'admin',params:{id:made.body.transfer.id},body:{reason:'Admin edit'}});assert.equal(denied.status,403);
  const edited=invoke('PATCH','/api/expenses/exchanges/:id',{role:'owner',params:{id:made.body.transfer.id},body:{amount:320000,receivedAmount:305000,source:'SB Enterprises',adjustmentLedger:'SB Enterprises old balance',adjustmentNote:'Corrected historical hisaab',date:'2099-06-01',reason:'Correct cash received'}});
  assert.equal(edited.status,200,JSON.stringify(edited.body));assert.equal(edited.body.transfer.adjustmentAmount,15000);assert.equal(edited.body.transfer.editedBy,'owner-user');
  const saved=JSON.parse(fs.readFileSync(path.join(path.dirname(process.env.DATA_PATH),'expenses.json'),'utf8'));const auditRow=saved.auditLog.findLast(x=>x.action==='MONEY_EXCHANGE_EDITED'&&x.subjectId===made.body.transfer.id);
  assert.ok(auditRow);assert.equal(auditRow.before.receivedAmount,300000);assert.equal(auditRow.after.receivedAmount,305000);assert.equal(auditRow.note,'Correct cash received');
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/Amount actually received/);assert.match(html,/Previous-balance ledger/);assert.match(html,/Edit exchange/);
});

test('Manage-authorized Admin can edit previewed manual money-trail entries while reconciled and generated rows stay protected',()=>{
  const receipt=invoke('POST','/api/expenses/receipts',{role:'owner',body:{nature:'SANKI',account:'Counter Cash',receiptType:'other_income',source:'Original source',amount:700,date:'2099-07-01',note:'Original note',proof:'/api/expenses/photo/receipt-edit.jpg'}});
  assert.equal(receipt.status,200,JSON.stringify(receipt.body));const id=receipt.body.receipt.id;
  const denied=invoke('PATCH','/api/expenses/ledger-entry',{role:'admin',body:{id,kind:'receipt',amount:750,date:'2099-07-02',source:'Correct source',note:'Correct note',reason:'Correction'}});assert.equal(denied.status,409);
  const preview=invoke('GET','/api/expenses/ledger-entry/edit-preview',{role:'admin',query:{id,kind:'receipt',nature:'SANKI',account:'Counter Cash'}});assert.equal(preview.status,200,JSON.stringify(preview.body));
  const edited=invoke('PATCH','/api/expenses/ledger-entry',{role:'admin',body:{id,kind:'receipt',fingerprint:preview.body.fingerprint,nature:'SANKI',account:'Counter Cash',amount:750,date:'2099-07-02',source:'Correct source',note:'Correct note',reason:'Corrected receipt'}});
  assert.equal(edited.status,200,JSON.stringify(edited.body));assert.equal(edited.body.entry.amount,750);assert.equal(edited.body.entry.source,'Correct source');assert.equal(edited.body.entry.date,'2099-07-02');
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Counter Cash',from:'2099-07-02',to:'2099-07-02'}}).body.entries.find(x=>x.id===id);assert.equal(ledger.credit,750);assert.equal(ledger.editable,true);assert.equal(ledger.source,'Correct source');
  const expenseStorePath=path.join(path.dirname(process.env.DATA_PATH),'expenses.json'),saved=JSON.parse(fs.readFileSync(expenseStorePath,'utf8'));saved.bankDateOverrides=saved.bankDateOverrides||{};saved.bankDateOverrides[id]={bankDate:'2099-07-02'};fs.writeFileSync(expenseStorePath,JSON.stringify(saved));
  const blocked=invoke('PATCH','/api/expenses/ledger-entry',{role:'owner',body:{id,kind:'receipt',amount:800,date:'2099-07-02',source:'Correct source',reason:'Should block'}});assert.equal(blocked.status,409);assert.match(blocked.body.error,/reconciled/i);
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/function entryEditButton/);assert.match(html,/Reason for editing — required/);assert.match(html,/\/api\/expenses\/ledger-entry/);
});

test('vendor overpayment is one ledger payment and the excess remains as vendor advance', () => {
  function approved(amount,date,particulars) {
    const made=historicalClaim({body:{date,vendor:'Running Balance Vendor',particulars,amount,billPhoto:'/api/expenses/photo/running-bill.jpg',qrPhoto:'/api/expenses/photo/running-qr.jpg',paymentType:'UPI'}});
    invoke('POST','/api/expenses/:id',{params:{id:made.body.expense.id},body:{ledger:'FLOWERS'},role:'owner'});
    invoke('POST','/api/expenses/:id/approve',{params:{id:made.body.expense.id},role:'owner'});
    return made.body.expense.id;
  }
  const first=approved(200,'2097-08-23','Opening flower expense'),second=approved(100,'2097-08-25','Second flower expense'),third=approved(100,'2097-08-26','Third flower expense');
  const paid=invoke('POST','/api/expenses/vendor-payments/batch',{role:'owner',body:{expenseIds:[first],amount:418,account:'Counter Cash',paymentProof:'/api/expenses/photo/payment-418.jpg',date:'2097-08-24',paymentType:'UPI',note:'One payment including vendor advance'}});
  assert.equal(paid.status,200,JSON.stringify(paid.body));assert.equal(paid.body.total,418);assert.equal(paid.body.allocations[0].amount,200);assert.equal(paid.body.vendorAdvanceCreated,218);
  const advance=paid.body.newVendorAdvance;assert.equal(advance.amount,218);assert.equal(advance.remainingAmount,218);assert.equal(advance.grossPaymentAmount,418);assert.equal(advance.allocatedExpenseAmount,200);
  const ledger=invoke('GET','/api/expenses/vendors',{role:'owner',query:{nature:'SANKI',from:'2097-08-23',to:'2097-08-26',search:'Running Balance Vendor'}}).body.vendors[0];
  assert.deepEqual(ledger.ledgerRows.map(x=>[x.date,x.type,x.in,x.out,x.balance]),[
    ['2097-08-23','Expense',0,200,200],['2097-08-24','Payment',418,0,-218],['2097-08-25','Expense',0,100,-118],['2097-08-26','Expense',0,100,-18]
  ]);
  assert.equal(ledger.ledgerRows.filter(x=>x.type==='Payment').length,1);assert.equal(ledger.ledgerRows.some(x=>x.type==='Vendor advance'),false);
  const expenseStorePath=path.join(path.dirname(process.env.DATA_PATH),'expenses.json'),saved=JSON.parse(fs.readFileSync(expenseStorePath,'utf8'));
  const storedPayment=saved.expenses[first].payments[0];assert.equal(storedPayment.amount,200);assert.equal(storedPayment.grossPaymentAmount,418);assert.equal(storedPayment.vendorAdvanceAmount,218);assert.equal(saved.vendorAdvances.find(x=>x.id===advance.id).remainingAmount,218);
  const spending=invoke('GET','/api/expenses/spending-dashboard',{role:'owner',query:{nature:'SANKI',from:'2097-08-24',to:'2097-08-24'}}).body.payments.filter(x=>x.id===first);
  assert.equal(spending.length,1);assert.equal(spending[0].amount,418);assert.equal(spending[0].expenseAllocationAmount,200);assert.equal(spending[0].vendorAdvanceAmount,218);
  const account=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Counter Cash',from:'2097-08-24',to:'2097-08-24'}}).body.entries.filter(x=>x.id===first+'/PAY-001');
  assert.equal(account.length,1);assert.equal(account[0].debit,418);assert.equal(account[0].vendorAdvanceAmount,218);
  const balances=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI',from:'2097-08-24',to:'2097-08-24'}}).body.accounts.find(x=>x.name==='Counter Cash');assert.equal(balances.spent,418);
});

test('All Expenses exposes a clear same-vendor consolidated payment selector', () => {
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/class="combined-pay-select"/);
  assert.match(html,/Select to combine/);
  assert.match(html,/Pay selected together/);
  assert.match(html,/openPay\(ids\[0\],ids\)/);
  assert.match(html,/Apply available vendor advance/);
  assert.match(html,/applyVendorCredit:applyVendorCredit/);
  assert.match(html,/New vendor advance/);
  assert.match(html,/Number\(p\.grossPaymentAmount\)\|\|Number\(p\.amount\)/);
  assert.match(html,/applied to this expense/);
  assert.match(html,/Enter the actual amount paid/);
  assert.match(html,/<div id="payCreditSummary"[^>]*><\/div><label class="payment-entry">/);
  assert.match(html,/payMode==='vendor'\?'\/api\/expenses\/vendor-payments\/batch'/);
  // Vendor payments may include an overpayment; reimbursements intentionally
  // cap the amount at the employee balance. Check the relevant form only.
  const vendorPaymentForm=html.slice(html.indexOf('// ── PAY dialog'),html.indexOf('window.openReimburse ='));
  assert.doesNotMatch(vendorPaymentForm,/payAmount'\)\.max=/);
});

test('one consolidated payment partially allocates across selected bills oldest first', () => {
  function approved(amount,date) {
    const made=historicalClaim({body:{date,vendor:'Partial Flower Vendor',amount,billPhoto:'/api/expenses/photo/pbill.jpg',paymentType:'Cash'}});
    invoke('POST','/api/expenses/:id',{params:{id:made.body.expense.id},body:{ledger:'FLOWERS'},role:'owner'});
    invoke('POST','/api/expenses/:id/approve',{params:{id:made.body.expense.id},role:'owner'});
    return made.body.expense.id;
  }
  const older=approved(5000,'2026-08-21'),newer=approved(5000,'2026-08-22');
  const paid=invoke('POST','/api/expenses/batch-pay',{role:'owner',body:{expenseIds:[newer,older],amount:7000,account:'Counter Cash',paymentProof:'/api/expenses/photo/partial-combined.jpg',date:'2026-08-22'}});
  assert.equal(paid.body.total,7000);
  assert.deepEqual(paid.body.allocations.map(x=>[x.expenseId,x.amount,x.status,x.balanceDue]),[[older,5000,'paid',0],[newer,2000,'partially_paid',3000]]);
  assert.equal(paid.body.expenses.find(x=>x.id===newer).payments.at(-1).batchTotal,7000);
  const over=invoke('POST','/api/expenses/batch-pay',{role:'owner',body:{expenseIds:[newer],amount:3001,account:'Counter Cash',paymentProof:'/api/expenses/photo/over.jpg'}});
  assert.equal(over.status,200);assert.equal(over.body.allocations[0].amount,3000);assert.equal(over.body.vendorAdvanceCreated,1);
});

test('approved self-paid expenses appear once in spending, vendor and personal account ledgers', () => {
  const created = historicalClaim({body:{date:'2026-08-21',ledger:'FOOD EXPENSE',vendor:'Self Paid Surface Vendor',particulars:'market supplies',amount:450,billPhoto:'/api/expenses/photo/self-bill.jpg',paidAlready:true,paymentType:'UPI',personalAccount:'Arshpreet 1919',personalPaymentProof:'/api/expenses/photo/self-pay.jpg'}});
  const id=created.body.expense.id;
  invoke('POST','/api/expenses/:id',{params:{id},body:{ledger:'FOOD EXPENSE'},role:'owner'});
  invoke('POST','/api/expenses/:id/approve',{params:{id},role:'owner'});
  const spending=invoke('GET','/api/expenses/spending-dashboard',{query:{from:'2026-08-21',to:'2026-08-21'},role:'owner'}).body;
  assert.equal(spending.payments.filter(p=>p.id===id).length,1);
  assert.equal(spending.payments.find(p=>p.id===id).kind,'Paid personally');
  const ledger=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Arshpreet 1919'},role:'owner'}).body;
  assert.equal(ledger.entries.find(x=>x.id.startsWith(id)).debit,450);
  const vendors=invoke('GET','/api/expenses/vendors',{query:{nature:'SANKI',search:'Self Paid Surface'},role:'owner'}).body;
  assert.equal(vendors.vendors[0].paid,450);
  assert.equal(vendors.vendors[0].outstanding,0);
});

test('unfinalized purchases stay out of sourcing ledger without changing procurement', () => {
  const procurementFile = path.join(tempDir, 'procurement.json');
  const original = { pos: {
    'PO-0001': { id:'PO-0001', status:'posted', postedAt:'2026-08-24T08:00:00.000Z', dateReceive:'2026-08-24', vendor:'LEGACY SUPPLIER', billNo:'OLD-1', newProducts:[{variants:[{qty:1,landed:2320}]}], existingAdds:[] },
    'PO-9001': { id:'PO-9001', status:'posted', postedAt:'2026-08-21T08:00:00.000Z', dateReceive:'2026-08-21', vendor:'CHINA SUPPLIER', billNo:'CN-77',
      newProducts:[{variants:[{qty:2,landed:500}]}], existingAdds:[{qty:1,landed:250}] }
  } };
  fs.writeFileSync(procurementFile, JSON.stringify(original));
  const pending = invoke('GET', '/api/expenses/pending-payments', { query:{nature:'SANKI'}, role:'owner' });
  assert.deepEqual(pending.body.purchases, []);
  assert.equal(pending.body.totalOutstanding, pending.body.expenses.reduce((n,e)=>n+e.balanceDue,0));
  const partial = invoke('POST', '/api/expenses/procurement-payables/:id/pay', { params:{id:'PO-9001'}, role:'owner', body:{amount:500,account:'Counter Cash',date:'2026-08-22',paymentProof:'/api/expenses/photo/proc-pay.jpg'} });
  assert.equal(partial.body.payable.balanceDue, 750);
  const ledger = invoke('GET', '/api/expenses/account-ledger', { query:{nature:'SANKI',account:'Counter Cash'}, role:'owner' }).body;
  assert.ok(ledger.entries.some(x => x.kind === 'purchase' && x.debit === 500));
  const sourcing=invoke('GET','/api/expenses/vendors',{query:{nature:'SANKI',source:'sourcing',from:'2026-08-01',to:'2026-08-31'},role:'owner'}).body;
  assert.ok(sourcing.vendors.every(v=>v.notes==='Advanced Purchases mediator'&&v.ledgerRows.every(x=>String(x.reference).startsWith('PO-'))),'ordinary expense vendors never enter the sourcing view');
  assert.equal(sourcing.vendors.some(v=>v.ledgerRows.some(x=>x.reference==='PO-0001')),false,'unfinalized POs are not LG payables');
  assert.deepEqual(JSON.parse(fs.readFileSync(procurementFile, 'utf8')), original);
});

test('advanced accounting workspaces are Owner/Admin only and claimant classification is forced', () => {
  const protectedGets = ['/api/expenses/pending-payments','/api/expenses/spending-dashboard','/api/expenses/reimbursements','/api/expenses/receivables','/api/expenses/vendors','/api/expenses/balances','/api/expenses/account-ledger'];
  protectedGets.forEach(route => assert.equal(invoke('GET', route, { query:{nature:'SANKI',account:'Counter Cash'}, role:'accounting' }).status, 403, route));
  const created = invoke('POST', '/api/expenses', { role:'accounting', body:{ledger:'FOOD EXPENSE',type:'fixed',vendor:'Forced Variable Vendor',amount:100,billPhoto:'/api/expenses/photo/forced.jpg',paymentType:'Cash'} });
  assert.equal(created.status, 200);
  assert.equal(created.body.expense.ledger, '');
  assert.equal(created.body.expense.type, 'variable');
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  assert.match(html, /cfg\.isAdmin\?'<div class="fld full"><label>Category/);
  assert.match(html, /if\(!cfg\.isAdmin\).*every non-Owner\/Admin user/);
  assert.match(html, /function syncApprovalsTab\(\)\{\s*var existing/);
  assert.doesNotMatch(html, /b\.dataset\.t\s*=\s*'approvals'/);
});

test('expense navigation uses collapsible groups and refunds render on the receivables page',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8'),refunds=fs.readFileSync(path.join(__dirname,'..','public','expense-refunds.js'),'utf8');
  ['accounting','ledgers','manage','audit'].forEach(group=>{assert.match(html,new RegExp('data-group-toggle="'+group+'"'));assert.match(html,new RegExp('data-tab-group="'+group+'"'));});
  assert.ok(html.indexOf('data-t="list"')<html.indexOf('data-t="pending"'));assert.ok(html.indexOf('data-t="pending"')<html.indexOf('data-t="receivables"'));assert.ok(html.indexOf('data-t="receivables"')<html.indexOf('data-t="spending"'));
  assert.ok(html.indexOf('data-t="vendors"')<html.indexOf('data-t="salaryledgers"'));assert.ok(html.indexOf('data-t="salaryledgers"')<html.indexOf('data-t="cash"'));assert.ok(html.indexOf('data-t="cash"')<html.indexOf('data-t="creditcards"'));assert.ok(html.indexOf('data-t="creditcards"')<html.indexOf('data-t="reimbursements"'));
  assert.doesNotMatch(html,/<button[^>]+data-t="refunds"/);assert.doesNotMatch(html,/<button[^>]+data-t="approvals"/);
  assert.match(html,/function toggleTabGroup\(name\)/);assert.match(html,/group\.classList\.toggle\('open',expanded\)/);assert.match(html,/button\.setAttribute\('aria-expanded',expanded\?'true':'false'\)/);
  assert.match(html,/id="rv_refunds_section"/);assert.match(html,/renderRefundsSection\('rv_refunds_section'\)/);assert.match(html,/if\(tp==='refunds'\)tp='receivables'/);
  assert.doesNotMatch(html,/data-receivables-view=/);assert.doesNotMatch(html,/receivablesSubview/);
  assert.match(refunds,/window\.renderRefundsSection/);assert.match(refunds,/refundHostId/);assert.doesNotMatch(refunds,/receivablesSubview|receivablesSubnav|bindReceivablesSubnav/);
});

test('account ledgers render an expandable one-click money trail', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  assert.match(html, /id="accountLedgerBookSelector"/);
  assert.match(html, /personalBook\?'Personal Ledgers':'Business Ledgers'/);
  assert.match(html, /ontoggle="if\(this\.open\)loadMoneyTrail/);
  assert.match(html, /Expenses paid '\+fmt\(expensesPaid\)/);
  assert.match(html, /Transfers out '\+fmt\(transfersOut\)/);
  assert.match(html, /Closing balance as of/);
  assert.match(html, /Entity \| Vendor \| Particulars/);
  assert.match(html, /data-cfdays="7"/);
  assert.match(html, /Reconciliation issue/);
  assert.match(html, /id="payOverrideReason"/);
  assert.match(html, /id="editPersonalAccount"/);
  assert.match(html, /id="editBillFile"/);
  assert.match(html, /Upload statement or register for reconciliation/);
  assert.match(html, /Upload or reconcile statement/);
  assert.match(html, /if\(recon\).*if\(reconcileEligible&&!isPaytmClearing&&!isGoKwikClearing\)loadBankStatement\(\)/);
  assert.match(html, /GoKwikReconciliation\.mount\(gokwikControls/);
  assert.match(html, /id="ledgerRecon" style="display:none/);
  assert.match(html, /id="bs_upload"/);
  assert.match(html, /id="bs_reconcile"/);
});

test('bank statement rows are normalized from cumulative Excel exports', () => {
  const file=path.join(tempDir,'axis-3645.xlsx'),sheet=XLSX.utils.json_to_sheet([
    {Date:'24/08/2026',Narration:'UPI reimbursement',Reference:'UTR720',Debit:'720.00',Credit:'',Balance:'1527.00'},
    {Date:'25/08/2026',Narration:'Customer receipt',Reference:'UTR500',Debit:'',Credit:'500',Balance:'2027'}
  ]),book=XLSX.utils.book_new();XLSX.utils.book_append_sheet(book,sheet,'Statement');XLSX.writeFile(book,file);
  const rows=parseBankStatementFile(file);
  assert.deepEqual(rows.map(x=>({date:x.date,debit:x.debit,credit:x.credit,reference:x.reference,balance:x.balance})),[
    {date:'2026-08-24',debit:720,credit:0,reference:'UTR720',balance:1527},
    {date:'2026-08-25',debit:0,credit:500,reference:'UTR500',balance:2027}
  ]);
});

test('IndusInd mobile PDF text separates compressed reference and money columns',()=>{
  const text=`Account Statement
159355468181
INDUS PRIVILEGE MAX
Transaction History
Statement Period: 15 Sep 2026 - 16 Sep 2026 Branch IFSC Code: INDB0000275
DateParticularsChq No/Ref NoWithdrawalDepositBalance
16 Sep 2026UPI/662588423738/DR/MEEN
M341926591.890.003139.12
15 Sep 2026UPI/662484075136/DR/OM
S47863674500.000.003731.01
15 Sep 2026UPI/625823976141/CR/BHARAT
S478092750.003000.004231.01`;
  const rows=parseBankStatementText(text);
  assert.equal(rows.length,3);assert.deepEqual(rows.map(x=>[x.reference,x.debit,x.credit,x.balance]),[['662588423738',591.89,0,3139.12],['662484075136',500,0,3731.01],['625823976141',0,3000,4231.01]]);assert.equal(rows.statementSummary.accountLast4,'8181');assert.equal(rows.statementSummary.validated,true);
});

test('IndusInd mobile PDF resolves ambiguous columns using the whole balance chain',()=>{
  const {selectIndusIndMobileCandidates}=require('../modules/expenses'),rows=[
    {description:'UPI/NEWER/DR/PAYEE',candidates:[{bankReference:'S87654321',debit:50,credit:0,balance:850}]},
    {description:'UPI/OLDER/DR/PAYEE',candidates:[{bankReference:'S12345678',debit:100,credit:0,balance:1000},{bankReference:'S1234567',debit:100,credit:0,balance:900}]}
  ];
  assert.equal(selectIndusIndMobileCandidates(rows),true);
  assert.equal(rows[1].bankReference,'S1234567');
  assert.equal(rows[0].balance,rows[1].balance+rows[0].credit-rows[0].debit);
});

test('IndusInd mobile PDF accepts a five-digit reference when the oldest amount is independently anchored',()=>{
  const text=`Account Statement
159355468181
INDUS PRIVILEGE MAX
Transaction History
Statement Period: 25 Sep 2026 - 25 Sep 2026 Branch IFSC Code: INDB0000275
DateParticularsChq No/Ref NoWithdrawalDepositBalance
25 Sep 2026UPI/663420034250/DR/RAJU
S9531050.000.00203.44
25 Sep 2026IMPS CHG
M7463622.950.00253.44`;
  assert.throws(()=>parseBankStatementText(text),/columns are ambiguous/);
  const rows=parseBankStatementText(text.replace('Transaction History','Opening Balance: 256.39\nTransaction History'));
  assert.deepEqual(rows.map(x=>[x.bankReference,x.debit,x.credit,x.balance]),[['S95310',50,0,203.44],['M746362',2.95,0,253.44]]);
  assert.equal(rows.statementSummary.validated,true);
});

test('password-protected PDF statements unlock without retaining the password', async()=>{
  const encoded='JVBERi0xLjMKJeLjz9MKMSAwIG9iago8PAovUHJvZHVjZXIgPGRiODkwODYwZWY+Cj4+CmVuZG9iagoyIDAgb2JqCjw8Ci9UeXBlIC9QYWdlcwovQ291bnQgMQovS2lkcyBbIDQgMCBSIF0KPj4KZW5kb2JqCjMgMCBvYmoKPDwKL1R5cGUgL0NhdGFsb2cKL1BhZ2VzIDIgMCBSCj4+CmVuZG9iago0IDAgb2JqCjw8Ci9Db250ZW50cyA1IDAgUgovTWVkaWFCb3ggWyAwIDAgNTk1LjI3NTYgODQxLjg4OTggXQovUmVzb3VyY2VzIDw8Ci9Gb250IDYgMCBSCi9Qcm9jU2V0IFsgL1BERiAvVGV4dCAvSW1hZ2VCIC9JbWFnZUMgL0ltYWdlSSBdCj4+Ci9Sb3RhdGUgMAovVHJhbnMgPDwKPj4KL1R5cGUgL1BhZ2UKL1BhcmVudCAyIDAgUgo+PgplbmRvYmoKNSAwIG9iago8PAovRmlsdGVyIFsgL0FTQ0lJODVEZWNvZGUgL0ZsYXRlRGVjb2RlIF0KL0xlbmd0aCAxMjQKPj4Kc3RyZWFtCtOaiZfHeo26mU0bv/Ncs9Z34Y3yuDxgoeAlqWTnialMAUwE2maqGS9xshp3eW6Xo+nFzYSyUEerBCDe4Xnp9CamonGfEzQ/Et6N3G62+lubDhCMvYmYzmzvxWWiZ08w4VDQ50vtq/l+1yCsv9xuPA0Y3HZPQ2VpSo9SrCAKZW5kc3RyZWFtCmVuZG9iago2IDAgb2JqCjw8Ci9GMSA3IDAgUgo+PgplbmRvYmoKNyAwIG9iago8PAovQmFzZUZvbnQgL0hlbHZldGljYQovRW5jb2RpbmcgL1dpbkFuc2lFbmNvZGluZwovTmFtZSAvRjEKL1N1YnR5cGUgL1R5cGUxCi9UeXBlIC9Gb250Cj4+CmVuZG9iago4IDAgb2JqCjw8Ci9WIDIKL1IgMwovTGVuZ3RoIDEyOAovUCA0Mjk0OTY3MjkyCi9GaWx0ZXIgL1N0YW5kYXJkCi9PIDw2YWM0N2Q5NDkwZGM2MGM3NzViZGU1YzQwNDc5ZTQ0MTI4NmYzNjQwOWQ5MzVlM2UwYzhjY2U0NjBlOTU3NmE0PgovVSA8MTg1NTViM2IxZGM5NjY1ODFjNWFlN2ZjMTgyZjhlM2EyOGJmNGU1ZTRlNzU4YTQxNjQwMDRlNTZmZmZhMDEwOD4KPj4KZW5kb2JqCnhyZWYKMCA5CjAwMDAwMDAwMDAgNjU1MzUgZiAKMDAwMDAwMDAxNSAwMDAwMCBuIAowMDAwMDAwMDU5IDAwMDAwIG4gCjAwMDAwMDAxMTggMDAwMDAgbiAKMDAwMDAwMDE2NyAwMDAwMCBuIAowMDAwMDAwMzY2IDAwMDAwIG4gCjAwMDAwMDA1ODEgMDAwMDAgbiAKMDAwMDAwMDYxMiAwMDAwMCBuIAowMDAwMDAwNzE5IDAwMDAwIG4gCnRyYWlsZXIKPDwKL1NpemUgOQovUm9vdCAzIDAgUgovSW5mbyAxIDAgUgovSUQgWyA8MzA2NjM0MzAzMzM3NjMzNzYyMzIzMjYzMzE2MjM3NjQ2MzM3NjUzOTY1MzQ2NDM0NjI2NDMwMzkzMDY1MzUzMD4gPDMwNjYzNDMwMzMzNzYzMzc2MjMyMzI2MzMxNjIzNzY0NjMzNzY1Mzk2NTM0NjQzNDYyNjQzMDM5MzA2NTM1MzA+IF0KL0VuY3J5cHQgOCAwIFIKPj4Kc3RhcnR4cmVmCjkzNAolJUVPRgo=',file=path.join(tempDir,'encrypted-statement.pdf');
  fs.writeFileSync(file,Buffer.from(encoded,'base64'));
  await assert.rejects(()=>parseBankStatementUpload(file,'statement.pdf'),/password protected/i);
  await assert.rejects(()=>parseBankStatementUpload(file,'statement.pdf','wrong'),/Incorrect statement password/i);
  const rows=await parseBankStatementUpload(file,'statement.pdf','secret123');assert.equal(rows.length,1);assert.deepEqual({date:rows[0].date,debit:rows[0].debit,balance:rows[0].balance},{date:'2026-09-01',debit:100,balance:900});
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/id="bs_password"/);assert.match(html,/never saved/);assert.match(html,/fd\.append\('password'/);
});

test('bank statement multipart fields are parsed before account permission is checked',()=>{
  const route=router.stack.find(x=>x.route&&x.route.path==='/api/expenses/bank-statements/import'&&x.route.methods.post);
  assert.ok(route);
  assert.equal(route.route.stack.length,3);
  assert.match(String(route.route.stack[0].handle.name),/multer/i);
  assert.match(route.route.stack[1].handle.toString(),/canAccessBankReconciliation/);
  assert.match(route.route.stack[1].handle.toString(),/unlinkSync/);
});

test('daily dashboard reminder highlights 3448 and 0425 statements through yesterday',()=>{
  assert.equal(invoke('GET','/api/expenses/reconciliation-reminders',{role:'claimant'}).status,403);
  const initial=invoke('GET','/api/expenses/reconciliation-reminders',{role:'owner'});assert.equal(initial.status,200);
  const required=initial.body.requiredThrough,olderDate=new Date(required+'T00:00:00Z');olderDate.setUTCDate(olderDate.getUTCDate()-2);const older=olderDate.toISOString().slice(0,10),expenseFile=path.join(tempDir,'expenses.json'),original=fs.existsSync(expenseFile)?fs.readFileSync(expenseFile,'utf8'):'',stored=original?JSON.parse(original):{};
  stored.bankStatements=stored.bankStatements||{};stored.bankStatements['Axis Bank 3448']={reconciledThrough:older,imports:[],transactions:{}};stored.bankStatements['Tiana 0425']={reconciledThrough:required,imports:[],transactions:{}};stored.bankStatements['IndusInd Bank 8181']={reconciledThrough:required,imports:[],transactions:{}};stored.cashReconciliations=[{id:'CCR-TEST',verifiedThrough:required,status:'approved'}];stored.bankReconciliationDrafts={'BRD-DAILY-3448':{id:'BRD-DAILY-3448',nature:'SANKI',account:'Axis Bank 3448',summary:{from:older,to:required}}};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const result=invoke('GET','/api/expenses/reconciliation-reminders',{role:'owner'});if(original)fs.writeFileSync(expenseFile,original);else fs.rmSync(expenseFile,{force:true});assert.equal(result.status,200);assert.ok(result.body.pendingCount>=1);
  const axis=result.body.reminders.find(x=>x.account==='Axis Bank 3448'),tiana=result.body.reminders.find(x=>x.account==='Tiana 0425');assert.equal(axis.status,'review_pending');assert.equal(axis.pendingDraft,true);assert.equal(axis.reconciledThrough,older);assert.match(axis.href,/tab=cash&account=Axis%20Bank%203448/);assert.equal(tiana.status,'up_to_date');assert.equal(tiana.needsStatement,false);
  const dashboard=fs.readFileSync(path.join(__dirname,'..','public','dashboard.html'),'utf8'),expensesUi=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(dashboard,/Account reconciliations pending/);assert.match(dashboard,/statement required/);assert.match(dashboard,/reconciliation-reminders/);assert.match(expensesUi,/id="ledgerReconciliationAttention"/);assert.match(expensesUi,/loadReconciliationAttention\(\)/);assert.match(expensesUi,/Account reconciliations pending/);assert.match(expensesUi,/get\('account'\)/);
});

test('reconciliation reminders include the approved bank, clearing, cash, Velocity and card schedules',()=>{
  const cardFile=path.join(tempDir,'credit-cards.json'),original=fs.existsSync(cardFile)?fs.readFileSync(cardFile,'utf8'):'',cards={cards:{'CC-1':{id:'CC-1',name:'HDFC',last4:'7376',cycleDay:21,active:true},'CC-2':{id:'CC-2',name:'ICICI',last4:'1006',cycleDay:11,active:true}},statements:{'CCS-1':{id:'CCS-1',cardId:'CC-1',status:'review',storedName:'hdfc.pdf',uploadedAt:'2026-10-01T00:00:00Z',periodFrom:'2026-08-22',periodTo:'2026-09-21',summary:{from:'2026-08-22',to:'2026-09-21'}},'CCS-MANUAL':{id:'CCS-MANUAL',cardId:'CC-2',status:'finalized',originalName:'Manual entry',storedName:'',summary:{format:'Manual',to:'2099-01-01'}}}};fs.writeFileSync(cardFile,JSON.stringify(cards));
  const result=invoke('GET','/api/expenses/reconciliation-reminders',{role:'owner'});if(original)fs.writeFileSync(cardFile,original);else fs.rmSync(cardFile,{force:true});assert.equal(result.status,200);const byAccount=name=>result.body.reminders.find(x=>x.account===name);assert.equal(byAccount('Axis Bank 3448').cadenceDays,2);assert.equal(byAccount('Tiana 0425').cadenceDays,7);assert.equal(byAccount('IndusInd Bank 8181').cadenceDays,2);assert.equal(byAccount('Counter Cash').cadenceDays,1);assert.equal(result.body.reminders.filter(x=>x.account==='Paytm Settlement Clearing').length,1,'Paytm report review and clearing use one universal reminder');assert.equal(byAccount('Paytm Settlement Clearing').cadenceDays,2);assert.match(byAccount('Paytm Settlement Clearing').href,/tab=cash&account=Paytm%20Settlement%20Clearing/);assert.equal(byAccount('Velocity reconciliation').cadenceDays,7);const hdfc=byAccount('HDFC 7376'),icici=byAccount('ICICI 1006');assert.equal(hdfc.cadenceDays,7);assert.equal(hdfc.status,'review_pending');assert.equal(icici.status,'statement_required','manual card entries do not count as a reconciled statement');assert.equal(hdfc.href,'/expenses.html?tab=creditcards');assert.match(byAccount('Velocity reconciliation').href,/account=Velocity/);
});

test('alternate-day and weekly bank reminders appear only when their cadence is reached',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),original=fs.existsSync(expenseFile)?fs.readFileSync(expenseFile,'utf8'):'',stored=original?JSON.parse(original):{},initial=invoke('GET','/api/expenses/reconciliation-reminders',{role:'owner'}),required=initial.body.requiredThrough,minus=days=>{const date=new Date(required+'T00:00:00Z');date.setUTCDate(date.getUTCDate()-days);return date.toISOString().slice(0,10);};
  stored.bankStatements={'Axis Bank 3448':{reconciledThrough:minus(1),imports:[],transactions:{}},'Tiana 0425':{reconciledThrough:minus(6),imports:[],transactions:{}},'IndusInd Bank 8181':{reconciledThrough:minus(1),imports:[],transactions:{}}};stored.bankReconciliationDrafts={};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  let view=invoke('GET','/api/expenses/reconciliation-reminders',{role:'owner'}).body.reminders;assert.equal(view.find(x=>x.account==='Axis Bank 3448').status,'up_to_date');assert.equal(view.find(x=>x.account==='Tiana 0425').status,'up_to_date');assert.equal(view.find(x=>x.account==='IndusInd Bank 8181').status,'up_to_date');
  stored.bankStatements['Axis Bank 3448'].reconciledThrough=minus(2);stored.bankStatements['Tiana 0425'].reconciledThrough=minus(7);stored.bankStatements['IndusInd Bank 8181'].reconciledThrough=minus(2);fs.writeFileSync(expenseFile,JSON.stringify(stored));view=invoke('GET','/api/expenses/reconciliation-reminders',{role:'owner'}).body.reminders;assert.equal(view.find(x=>x.account==='Axis Bank 3448').status,'statement_required');assert.equal(view.find(x=>x.account==='Tiana 0425').status,'statement_required');assert.equal(view.find(x=>x.account==='IndusInd Bank 8181').status,'statement_required');
  if(original)fs.writeFileSync(expenseFile,original);else fs.rmSync(expenseFile,{force:true});
});

test('Prashant Counter Cash verification requires Owner approval and never posts an adjustment',()=>{
  const genericPost=router.stack.find(item=>item.route&&item.route.path==='/api/expenses/:id'&&item.route.methods.post);assert.ok(genericPost,'generic expense update route exists');
  let nextCalled=false;genericPost.route.stack[0].handle({params:{id:'cash-reconciliations'}},{},()=>{nextCalled=true;});assert.equal(nextCalled,true,'cash verification POST falls through to its dedicated route');
  const expenseFile=path.join(tempDir,'expenses.json'),original=fs.existsSync(expenseFile)?fs.readFileSync(expenseFile,'utf8'):'',stored=original?JSON.parse(original):{};stored.cashReconciliations=[];stored.cashReconciliationSeq=0;stored.adjustments=stored.adjustments||[];fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const today=indiaBusinessDate(),ledger=invoke('GET','/api/expenses/account-ledger',{role:'claimant',username:'prashant',query:{nature:'SANKI',account:'Counter Cash',from:today,to:today}});assert.equal(ledger.status,200);const adjustmentCount=stored.adjustments.length;
  const countedBalance=Math.max(0,ledger.body.balance),note=countedBalance===ledger.body.balance?'':'Test physical count differs from the ledger';
  const requested=invoke('POST','/api/expenses/cash-reconciliations',{role:'claimant',username:'prashant',body:{verifiedThrough:today,countedBalance,note}});assert.equal(requested.status,200);assert.equal(requested.body.approvalPending,true);assert.equal(requested.body.verification.status,'pending');assert.equal(invoke('POST','/api/expenses/cash-reconciliations/:id/decision',{role:'claimant',username:'prashant',params:{id:requested.body.verification.id},body:{decision:'approve'}}).status,403);
  const approved=invoke('POST','/api/expenses/cash-reconciliations/:id/decision',{role:'owner',params:{id:requested.body.verification.id},body:{decision:'approve'}});assert.equal(approved.status,200);assert.equal(approved.body.verification.status,'approved');const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(after.adjustments.length,adjustmentCount);assert.equal(after.cashReconciliations[0].approvedBy,'owner-user');
  const summary=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI',from:today,to:today}}),cash=summary.body.accounts.find(x=>x.name==='Counter Cash');assert.equal(cash.reconciled,true);assert.equal(cash.reconciledThrough,today);assert.equal(cash.reconciledBy,'owner-user');
  const reconciledLedger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Counter Cash',from:today,to:today}});assert.equal(reconciledLedger.body.reconciled,true);assert.equal(reconciledLedger.body.reconciledThrough,today);assert.equal(reconciledLedger.body.lastReconciliation.manualCashVerification,true);
  if(original)fs.writeFileSync(expenseFile,original);else fs.rmSync(expenseFile,{force:true});
});

test('any manual ledger movement can be linked to a bank row, remarked and undone',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),now=new Date().toISOString();
  stored.openingBalances=stored.openingBalances||{};stored.openingBalances['Axis Bank 3448']=53341;
  stored.transfers=stored.transfers||[];stored.transfers.push({id:'TR-LINK-ALL',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Axis Bank 3448',toAccount:'Prashant Axis 3645',amount:3341,date:'2026-08-25',proof:'/proof.jpg'});
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts['BRD-LINK-ALL']={id:'BRD-LINK-ALL',account:'Axis Bank 3448',nature:'SANKI',transactions:[{date:'2026-08-24',description:'IFT transfer',reference:'BANK3341',debit:3341,credit:0,balance:50000}],summary:{from:'2026-08-24',to:'2026-08-25',openingBalance:53341,closingBalance:50000,totalDebits:3341,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',originalName:'link.csv',fileHash:'link',createdAt:now,createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const linked=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',body:{draftId:'BRD-LINK-ALL',rowId:'bank-0',action:'link_existing',appId:'TR-LINK-ALL',reason:'Bank date is final',remark:'Verified transfer'}});
  assert.equal(linked.status,200,JSON.stringify(linked.body));assert.ok(linked.body.rows.some(x=>x.status==='resolved'&&x.bank&&x.app&&x.app.id==='TR-LINK-ALL'));
  let immediatelySaved=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(immediatelySaved.bankDateOverrides['TR-LINK-ALL'].bankDate,'2026-08-24');assert.equal(immediatelySaved.bankDateOverrides['TR-LINK-ALL'].originalDate,'2026-08-25');
  const remarked=invoke('POST','/api/expenses/bank-statements/remark',{role:'admin',body:{draftId:'BRD-LINK-ALL',remark:'August continuation statement'}});assert.equal(remarked.body.periodRemark,'August continuation statement');
  const undone=invoke('POST','/api/expenses/bank-statements/undo',{role:'admin',body:{draftId:'BRD-LINK-ALL',rowId:'bank-0'}});assert.equal(undone.status,200);assert.ok(undone.body.rows.some(x=>x.id==='bank-0'&&x.status!=='resolved'));
  assert.equal(invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',body:{draftId:'BRD-LINK-ALL',rowId:'bank-0',action:'link_existing',appId:'TR-LINK-ALL',reason:'Bank date is final'}}).status,200);
  const final=invoke('POST','/api/expenses/bank-statements/finalize',{role:'admin',body:{draftId:'BRD-LINK-ALL'}});assert.equal(final.status,200,JSON.stringify(final.body));
  const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(after.bankDateOverrides['TR-LINK-ALL'].originalDate,'2026-08-25');assert.equal(after.bankDateOverrides['TR-LINK-ALL'].bankDate,'2026-08-24');
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('confirming a displayed possible match needs particulars but no second bank selection and finalizes with the bank date',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='Axis Bank 3448',id='BRD-CONFIRM-DISPLAYED',appId='TR-CONFIRM-DISPLAYED',amount=4321.23;
  stored.transfers=stored.transfers||[];stored.transfers.push({id:appId,nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Prashant Axis 3645',amount,date:'2098-01-01',proof:'/proof.jpg'});
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,account,nature:'SANKI',transactions:[{date:'2098-01-02',description:'Miscellaneous official debit',reference:'QZ983274',debit:amount,credit:0,balance:0}],summary:{from:'2098-01-01',to:'2098-01-02',openingBalance:amount,closingBalance:0,totalDebits:amount,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',originalName:'confirm.csv',fileHash:'confirm',createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const before=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'admin',body:{draftId:id,account}});assert.equal(before.status,200);const suggested=before.body.rows.find(x=>x.bank&&x.app&&x.app.id===appId);assert.equal(suggested.status,'possible_match');
  const confirmed=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',body:{draftId:id,rowId:suggested.id,action:'accept_match',particulars:'Confirmed displayed match for the supplier payment'}});assert.equal(confirmed.status,200,JSON.stringify(confirmed.body));assert.equal(confirmed.body.rows.find(x=>x.id===suggested.id).resolution.appId,appId);
  const aligned=invoke('POST','/api/expenses/bank-statements/resolve-balance',{role:'admin',body:{draftId:id,amount:confirmed.body.proposedOpening+confirmed.body.balanceDifference,reason:'Align isolated confirmation test'}});assert.equal(aligned.status,200);assert.equal(aligned.body.canFinalize,true);
  const draftSnapshot=JSON.parse(JSON.stringify(JSON.parse(fs.readFileSync(expenseFile,'utf8')).bankReconciliationDrafts[id])),finalized=invoke('POST','/api/expenses/bank-statements/finalize',{role:'admin',body:{draftId:id}});assert.equal(finalized.status,200,JSON.stringify(finalized.body));applyFinalizedConfirmedMatches(draftSnapshot,'prashant');const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(after.bankDateOverrides[appId].originalDate,'2098-01-01');assert.equal(after.bankDateOverrides[appId].bankDate,'2098-01-02');assert.match(after.bankDateOverrides[appId].remark,/Confirmed displayed match/);fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('Payables groups same-name vendor bills without merging their records',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/vendorPayableGroups\(d\.expenses\)/);assert.match(html,/approved bills grouped under this vendor/);assert.match(html,/sorted\.map\(payableExpenseCard\)\.join\(''\)/);assert.match(html,/function payableExpenseCard\(e\)\{return expenseCard\(e,null,\{showRemainingDue:true,hideCombinedPaymentSelector:true\}\);\}/);});

test('unmatching a suggested pair separates both entries and remembers the required reason',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='Axis Bank 3448',id='BRD-UNMATCH-SUGGESTION',appId='EX-UNMATCH/PAY-001';
  stored.expenses['EX-UNMATCH']={id:'EX-UNMATCH',date:'2098-03-02',nature:'SANKI',status:'paid',approvedAt:'2098-03-02T10:00:00Z',vendor:'Zepto',particulars:'Zepto',ledger:'FOOD EXPENSE',amount:107,paidAmount:107,payments:[{id:'PAY-001',date:'2098-03-02',amount:107,account}]};
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,account,nature:'SANKI',transactions:[{date:'2098-03-01',description:'UPI TUSHAR KUMAR',reference:'624022552635',debit:100,credit:0,balance:0}],summary:{from:'2098-03-01',to:'2098-03-02',openingBalance:100,closingBalance:0,totalDebits:100,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const before=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'admin',body:{draftId:id,account}}).body,pair=before.rows.find(x=>x.bank&&x.app&&x.app.id===appId);assert.equal(pair.status,'amount_mismatch');
  assert.equal(invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',body:{draftId:id,rowId:pair.id,action:'unmatch_suggestion'}}).status,400,'an unmatch reason is mandatory');
  const after=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',body:{draftId:id,rowId:pair.id,action:'unmatch_suggestion',reason:'Different merchant and amount'}});assert.equal(after.status,200,JSON.stringify(after.body));assert.ok(after.body.rows.some(x=>x.id===pair.id&&x.status==='missing_in_app'&&!x.app));assert.ok(after.body.rows.some(x=>x.status==='missing_in_bank'&&x.app&&x.app.id===appId&&!x.bank));
  const saved=JSON.parse(fs.readFileSync(expenseFile,'utf8')).bankReconciliationDrafts[id];assert.equal(saved.matchingExclusions[pair.id].appId,appId);assert.equal(saved.matchingExclusions[pair.id].reason,'Different merchant and amount');
  const refreshed=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'admin',body:{draftId:id,account}}).body;assert.equal(refreshed.rows.some(x=>x.bank&&x.app&&x.app.id===appId),false,'the rejected pair must stay separated after refresh');fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('matched and suggested reviews expose an Unmatch action with a reason form',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/\['possible_match','amount_mismatch','matched'\]\.includes\(row\.status\).*?>Unmatch transactions<\/button>/);assert.match(html,/resolution\.action==='accept_match'/);assert.match(html,/Unmatch transactions/);assert.match(html,/Neither entry will be deleted or excluded/);});

test('reimbursement differences above ₹1 can use a separate bank charge while smaller differences cannot',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/smallCharge>1&&smallCharge<=5/);assert.match(html,/if\(charge>0&&charge<=1\)/);assert.match(html,/Match \+ record.*bank charge/);assert.match(html,/action:'split_allocation'.*chargeCategory:'BANK CHARGES'/);assert.match(html,/difference recorded as bank charge/);});

test('a split bank-charge resolution consumes its reimbursement instead of leaving it missing in bank',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),baseline=fs.readFileSync(expenseFile,'utf8');
  try{const s=JSON.parse(baseline),account='Axis Bank 3448',draftId='BRD-SPLIT-CONSUMES-APP',appId='EX-SPLIT-CHARGE/REIM-001';s.expenses=s.expenses||{};s.expenses['EX-SPLIT-CHARGE']={id:'EX-SPLIT-CHARGE',nature:'SANKI',status:'approved',vendor:'Test claimant',amount:628.75,reimbursementPayments:[{id:'REIM-001',account,amount:628.75,date:'2099-11-06'}],payments:[]};s.bankReconciliationDrafts=s.bankReconciliationDrafts||{};s.bankReconciliationDrafts[draftId]={id:draftId,account,nature:'SANKI',transactions:[{date:'2099-11-06',description:'IMPS reimbursement plus charge',reference:'SPLIT-63195',debit:631.95,credit:0,balance:0}],summary:{from:'2099-11-06',to:'2099-11-06',openingBalance:631.95,closingBalance:0,totalDebits:631.95,totalCredits:0,validated:true},resolutions:{'bank-0':{action:'split_allocation',appId:'',principalAmount:628.75,chargeAmount:3.2,chargeCategory:'BANK CHARGES',reason:'Matched reimbursement with ₹3.20 bank charge'},'app-73':{action:'linked_split',appId,reason:'Linked as principal component of bank-0'}},matchingPolicy:'strict_identity_v3',createdBy:'owner-user'};fs.writeFileSync(expenseFile,JSON.stringify(s));const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId,account}}).body,row=view.rows.find(x=>x.id==='bank-0');assert.equal(row.status,'resolved');assert.equal(view.rows.some(x=>x.status==='missing_in_bank'&&x.app&&x.app.id===appId),false);assert.equal(view.unresolved,0);}finally{fs.writeFileSync(expenseFile,baseline);}
});

test('loading an account ledger never auto-opens an unfinished reconciliation form',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8'),render=html.slice(html.indexOf('function renderBankReconciliation'),html.indexOf('function renderBankContinuityEvidence'));assert.doesNotMatch(render,/showBankReconForm|showModal|restoreBankReconForm/);assert.doesNotMatch(html,/function restoreBankReconForm/);assert.match(html,/official transaction date will be.*bank statement when finalized/);});

test('reviewed bank transactions can finalize while the closing balance remains pending',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),original=fs.readFileSync(expenseFile,'utf8'),account='Prashant Axis 3645',draftId='BRD-DEFER-BALANCE';
  const store={expenses:{'EX-DEFER':{id:'EX-DEFER',date:'2098-02-01',nature:'SANKI',status:'paid',approvedAt:'2098-02-01T10:00:00Z',vendor:'Acme Supplies',particulars:'Acme Supplies',amount:100,paidAmount:100,payments:[{id:'PAY-001',date:'2098-02-01',amount:100,account}]}},receivables:{},vendors:{'acme supplies':{name:'Acme Supplies'}},vendorsByNature:{SAMAST:{},PERSONAL:{}},accounts:[],people:[],openingBalances:{[account]:0},openingBalancesByNature:{SAMAST:{},PERSONAL:{}},adjustments:[],transfers:[],receipts:[],vendorOpeningPayables:[],vendorAdvances:[],paytmSettlements:[],reconciliationExpenses:[],bankDateOverrides:{},bankStatements:{},bankReconciliationDrafts:{[draftId]:{id:draftId,account,nature:'SANKI',transactions:[{date:'2098-02-01',description:'UPI/ACME SUPPLIES',reference:'ACME-100',debit:100,credit:0,balance:0}],summary:{from:'2098-02-01',to:'2098-02-01',openingBalance:100,totalDebits:100,totalCredits:0,closingBalance:0,validated:true},resolutions:{},matchingPolicy:'strict_identity_v3',createdAt:'2098-02-01T12:00:00Z',expiresAt:'2098-02-08T12:00:00.000Z'}},auditLog:[],auditSeq:0,oneTimeMigrations:{'owner-reset-all-bank-reconciliation-2026-09-04-v2':{result:'already_applied'}}};
  try{
    fs.writeFileSync(expenseFile,JSON.stringify(store));
    const blocked=invoke('POST','/api/expenses/bank-statements/finalize',{role:'admin',body:{draftId}});assert.equal(blocked.status,409);assert.match(blocked.body.error,/closing balance differs/i);
    const finalized=invoke('POST','/api/expenses/bank-statements/finalize',{role:'admin',body:{draftId,deferClosingBalance:true}});assert.equal(finalized.status,200,JSON.stringify(finalized.body));assert.equal(finalized.body.balanceReconciled,false);assert.equal(finalized.body.balanceDifference,100);
    const saved=JSON.parse(fs.readFileSync(expenseFile,'utf8')),book=saved.bankStatements[account],record=book.imports.at(-1);assert.equal(saved.openingBalances[account],0,'no opening-balance adjustment is posted');assert.equal(saved.bankReconciliationDrafts[draftId],undefined);assert.equal(book.lastReconciliation.transactionsReconciled,true);assert.equal(book.lastReconciliation.balanceReconciled,false);assert.equal(book.lastReconciliation.reconciled,false);assert.equal(record.closingBalanceDeferred,true);assert.equal(record.balanceDifference,100);
  }finally{fs.writeFileSync(expenseFile,original);}
});

test('reconciliation carries earlier ledger movements into the chronological statement opening',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),original=fs.readFileSync(expenseFile,'utf8'),account='Axis Bank 3448',draftId='BRD-PERIOD-OPENING';
  try{
    const store=JSON.parse(original);store.expenses={};store.receivables={};store.adjustments=[];store.receipts=[];store.vendorAdvances=[];store.paytmSettlements=[];store.reconciliationExpenses=[];store.bankTruthMovements=[];store.bankDateOverrides={};store.bankStatements={};store.openingBalances={[account]:47844.86};store.transfers=[{id:'TR-BEFORE-PERIOD',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Counter Cash',toAccount:account,amount:21000,date:'2026-08-12'},{id:'TR-IN-PERIOD',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Counter Cash',toAccount:account,amount:1000,date:'2026-08-22'}];store.bankReconciliationDrafts={[draftId]:{id:draftId,account,nature:'SANKI',transactions:[{date:'2026-08-22',description:'Cash deposit',reference:'DEP-1000',debit:0,credit:1000,balance:48844.86}],summary:{from:'2026-08-22',to:'2026-08-22',openingBalance:47844.86,totalDebits:0,totalCredits:1000,closingBalance:48844.86,validated:true},resolutions:{},matchingPolicy:'strict_identity_v3',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'}};fs.writeFileSync(expenseFile,JSON.stringify(store));
    const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId,account}});assert.equal(view.status,200,JSON.stringify(view.body));assert.equal(view.body.currentOpening,68844.86);assert.equal(view.body.historicalOpeningNet,21000);assert.equal(view.body.postedPeriodNet,1000);assert.equal(view.body.ledgerClosing,69844.86);assert.equal(view.body.balanceDifference,-21000);assert.equal(view.body.balanceResolved,false);
  }finally{fs.writeFileSync(expenseFile,original);}
});

test('Axis 3448 complaint hold reduces usable funds without changing bank reconciliation truth',()=>{
  const balances=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI',to:'2026-09-29'}}).body,axis=balances.accounts.find(x=>x.name==='Axis Bank 3448');
  assert.equal(axis.restrictedAmount,45398);assert.equal(Math.round((axis.statementBalance-axis.balance)*100)/100,45398);
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448',from:'2026-08-22',to:'2026-09-29'}}).body,hold=ledger.entries.find(x=>x.id==='HOLD-AXIS3448-COMPLAINT');
  assert.equal(hold.debit,45398);assert.equal(hold.description,'Temporary blocked amount');assert.equal(Math.round((ledger.statementBalance-ledger.balance)*100)/100,45398);
});

test('bank UI offers transaction finalization when only the closing balance is pending',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/d\.canFinalizeTransactions\?'inline-flex'/);assert.match(html,/Finalize reviewed transactions — balance pending/);assert.match(html,/Confirm: submit transactions for finalization/);assert.match(html,/dataset\.confirmPending/);assert.match(html,/deferClosingBalance:deferClosingBalance/);assert.match(html,/Transactions ✓ · Balance pending/);});

test('excluded statement rows remain bank truth without becoming expenses or Results',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),original=fs.readFileSync(expenseFile,'utf8'),account='Prashant Axis 3645',draft={id:'BRD-BANK-TRUTH',nature:'SANKI',account,transactions:[{date:'2098-04-01',description:'Personal purchase',reference:'PSNL-100',debit:100,credit:0},{date:'2098-04-01',description:'Personal receipt',reference:'PSNL-40',debit:0,credit:40}],resolutions:{'bank-0':{action:'exclude',reason:'PSNL'},'bank-1':{action:'exclude',reason:'PSNL'}}};
  try{
    const store=JSON.parse(original);store.bankTruthMovements=[];store.bankReconciliationDrafts={};store.oneTimeMigrations=store.oneTimeMigrations||{};store.oneTimeMigrations['owner-reset-all-bank-reconciliation-2026-09-04-v2']={result:'already_applied'};fs.writeFileSync(expenseFile,JSON.stringify(store));
    retainFinalizedFixtureRows(draft);
    applyFinalizedBankTruth(draft,'prashant');applyFinalizedBankTruth(draft,'prashant');
    const saved=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(saved.bankTruthMovements.length,2,'finalization is idempotent');assert.equal(saved.bankTruthMovements.reduce((n,x)=>n+x.credit-x.debit,0),-60);assert.equal(saved.reconciliationExpenses.some(x=>x.reconciliationDraft===draft.id),false);
    const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account,from:'2098-04-01',to:'2098-04-01'}}).body;assert.equal(ledger.entries.filter(x=>x.kind==='bank_truth').length,2);
    const balances=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI',from:'2098-04-01',to:'2098-04-01'}}).body,summary=balances.accounts.find(x=>x.name===account);assert.equal(summary.excludedBankIn,40);assert.equal(summary.excludedBankOut,100);assert.equal(summary.periodNet,0,'excluded 3645 movements remain visible for audit but have no company-balance effect');
  }finally{fs.writeFileSync(expenseFile,original);}
});

test('3645 carries excluded bank truth into later statement periods and keeps one salary-advance bank match',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),original=fs.readFileSync(expenseFile,'utf8'),account='Prashant Axis 3645';
  try{
    const s=JSON.parse(original);s.bankTruthMovements=[];s.transfers=(s.transfers||[]).filter(x=>x.id!=='TR-00052');s.transfers.push({id:'TR-00052',date:'2026-09-02',amount:10000,fromNature:'SANKI',fromAccount:'Axis Bank 3448',toNature:'SANKI',toAccount:account,classification:'salary_advance',salaryAdvanceId:'ADV-00030'});s.oneTimeMigrations=s.oneTimeMigrations||{};delete s.oneTimeMigrations['repair-prashant-3645-10000-advance-draft-single-match-v1'];
    s.bankReconciliationDrafts={prior:{id:'prior',nature:'SANKI',account,transactions:[{date:'2026-09-01',description:'Personal debit',reference:'P100',debit:100,credit:0,balance:10}],summary:{from:'2026-09-01',to:'2026-09-03',closingBalance:10},resolutions:{'bank-0':{action:'exclude',reason:'Personal'}}},current:{id:'current',nature:'SANKI',account,transactions:[{date:'2026-09-04',description:'Personal credit',reference:'P20',debit:0,credit:20,balance:50}],summary:{from:'2026-09-04',to:'2026-09-05',closingBalance:50},resolutions:{'bank-0':{action:'exclude',reason:'Personal'}}},advance:{id:'advance',nature:'SANKI',account,transactions:[{date:'2026-09-02',description:'Salary advance deposit',reference:'ADV-BANK',debit:0,credit:10000,balance:10000}],summary:{from:'2026-09-02',to:'2026-09-02',closingBalance:10000},resolutions:{'bank-0':{action:'create_internal_transfer',otherAccount:'Axis Bank 3448',reason:'Advance'},'app-0':{action:'link_existing',appId:'TR-00052',reason:'Advance'}}}};fs.writeFileSync(expenseFile,JSON.stringify(s));
    const current=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'admin',body:{draftId:'current',account}}).body;assert.equal(current.actualBankClosing,50);assert.equal(current.excludedBankNet,9920);assert.equal(current.bankClosing,-9870,'personal exclusions and the salary-advance receipt are both removed from 3645 company funds');
    const advance=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'admin',body:{draftId:'advance',account}}).body,linked=advance.rows.find(x=>x.id==='bank-0');assert.equal(linked.resolution.action,'link_existing');assert.equal(linked.app.id,'TR-00052');assert.equal(advance.rows.filter(x=>x.app&&x.app.id==='TR-00052').length,1);
  }finally{fs.writeFileSync(expenseFile,original);}
});

test('a missing internal transfer can be created from an official bank row without fabricated proof',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),now=new Date().toISOString(),account='Prashant Axis 3645',id='BRD-CREATE-TRANSFER';
  stored.bankReconciliationDrafts[id]={id,account,nature:'SANKI',transactions:[{date:'2098-10-09',description:'New transfer from Axis 3448',reference:'629100001234',debit:0,credit:1203,balance:1203}],summary:{from:'2098-10-09',to:'2098-10-09',openingBalance:0,closingBalance:1203,totalDebits:0,totalCredits:1203,validated:true},resolutions:{},temporaryFile:'',createdAt:now,createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const resolved=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',body:{draftId:id,rowId:'bank-0',action:'create_internal_transfer',otherAccount:'Axis Bank 3448',reason:'Second bank-confirmed transfer'}});assert.equal(resolved.status,200,JSON.stringify(resolved.body));assert.equal(resolved.body.rows.find(x=>x.id==='bank-0').status,'resolved');
  const afterResolve=JSON.parse(fs.readFileSync(expenseFile,'utf8'));retainFinalizedFixtureRows(afterResolve.bankReconciliationDrafts[id]);applyFinalizedInternalTransfers(afterResolve.bankReconciliationDrafts[id],'prashant');const after=JSON.parse(fs.readFileSync(expenseFile,'utf8')),transfer=after.transfers.find(x=>x.reconciliationDraft===id);
  assert.equal(transfer.fromAccount,'Axis Bank 3448');assert.equal(transfer.toAccount,account);assert.equal(transfer.amount,1203);assert.equal(transfer.bankStatementEvidence,true);assert.equal((after.auditLog||[]).some(x=>x.action==='BANK_CONFIRMED_TRANSFER_CREATED'&&x.subjectId===transfer.id),true);
  const issues=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account}}).body.reconciliationIssues;assert.equal(issues.some(x=>x.reference===transfer.id&&x.code==='missing_transfer_proof'),false);
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('bank review offers bank-confirmed transfers including direct Counter Cash and 3448 actions',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/Create missing internal transfer/);assert.match(html,/id="brOtherAccount"/);assert.match(html,/action:'create_internal_transfer'/);assert.match(html,/Counter Cash → Axis 3448/);assert.match(html,/Axis 3448 → Counter Cash/);});

test('Prashant can record Counter Cash into Axis 3448 directly from bank reconciliation',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),id='BRD-PRASHANT-CASH-TO-3448';
  stored.bankReconciliationDrafts[id]={id,account:'Axis Bank 3448',nature:'SANKI',transactions:[{date:'2026-10-01',description:'THIRD PARTY CASH DEP/BNA',reference:'CASH-23000',debit:0,credit:23000,balance:23000}],summary:{from:'2026-10-01',to:'2026-10-01',openingBalance:0,closingBalance:23000,totalDebits:0,totalCredits:23000,validated:true},resolutions:{},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const made=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'admin',body:{draftId:id,rowId:'bank-0',sourceKind:'internal',fromNature:'SANKI',fromAccount:'Counter Cash',classification:'internal_transfer',note:'Counter Cash deposited into Axis Bank 3448'}});
  assert.equal(made.status,200,JSON.stringify(made.body));assert.equal(made.body.transfer.fromAccount,'Counter Cash');assert.equal(made.body.transfer.toAccount,'Axis Bank 3448');assert.equal(made.body.transfer.amount,23000);assert.equal(made.body.transfer.createdBy,'prashant');assert.equal(made.body.rows.find(x=>x.id==='bank-0').status,'resolved');
  const deniedId='BRD-PRASHANT-DISALLOWED-TO-3448';stored.bankReconciliationDrafts[deniedId]={...stored.bankReconciliationDrafts[id],id:deniedId,resolutions:{},transactions:[{...stored.bankReconciliationDrafts[id].transactions[0],reference:'DISALLOWED-8181'}]};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const incoming=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'admin',body:{draftId:deniedId,rowId:'bank-0',sourceKind:'internal',fromNature:'SANKI',fromAccount:'IndusInd Bank 8181',classification:'internal_transfer',note:'Transfer from reconciled 8181'}});assert.equal(incoming.status,200,JSON.stringify(incoming.body));
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('Velocity is a clearing ledger and White Wizard credits request remittance evidence',()=>{const config=invoke('GET','/api/expenses/config',{role:'owner'}).body,html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.ok(config.ledgerAccountsByNature.SANKI.includes('Velocity'));assert.ok(config.transferAccountsByNature.SANKI.includes('Velocity'));assert.equal(config.bankAccountsByNature.SANKI.includes('Velocity'),false);assert.match(html,/Upload Velocity remittance/);assert.match(html,/uploadVelocityRemittanceForBank/);});

test('White Wizard bank credit offers and records a verified VC settlement fallback',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/Record VC settlement/);assert.match(html,/openVelocityBankSettlement/);
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),draftId='BRD-VELOCITY-BANK-FALLBACK',date='2098-06-03',reference='IN20981549999999';
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[draftId]={id:draftId,account:'Axis Bank 3448',nature:'SANKI',transactions:[{date,description:'NEFT/'+reference+'/WHITE WIZARD TECHNOLOGIES PRI',reference,debit:0,credit:3547,balance:3547}],summary:{from:date,to:date,openingBalance:0,closingBalance:3547,totalDebits:0,totalCredits:3547,validated:true},resolutions:{},matchingPolicy:'strict_identity_v3',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const resolved=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId,rowId:'bank-0',action:'create_internal_transfer',otherNature:'SANKI',otherAccount:'Velocity',principalAmount:3547,chargeAmount:0,reason:'VC settlement verified from Axis bank statement'}});assert.equal(resolved.status,200,JSON.stringify(resolved.body));assert.equal(resolved.body.rows.find(x=>x.id==='bank-0').resolution.velocitySettlement,true);
  const staged=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(staged.bankReconciliationDrafts[draftId].resolutions['bank-0'].velocitySettlement,true);retainFinalizedFixtureRows(staged.bankReconciliationDrafts[draftId]);applyFinalizedInternalTransfers(staged.bankReconciliationDrafts[draftId],'owner-user');
  const after=JSON.parse(fs.readFileSync(expenseFile,'utf8')),transfer=after.transfers.find(x=>x.reconciliationDraft===draftId);assert.equal(transfer.fromAccount,'Velocity');assert.equal(transfer.toAccount,'Axis Bank 3448');assert.equal(transfer.amount,3547);assert.equal(transfer.bankReference,reference);
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('Velocity COD settlement creates one linked transfer into Axis 3448',()=>{const made=invoke('POST','/api/expenses/transfers',{role:'owner',body:{nature:'SANKI',fromAccount:'Velocity',toAccount:'Axis Bank 3448',amount:12345,date:'2098-04-01',proof:'/api/expenses/photo/velocity.jpg',note:'White Wizard Technologies COD settlement'}});assert.equal(made.status,200,JSON.stringify(made.body));const velocity=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Velocity',from:'2098-04-01',to:'2098-04-01'}}).body.entries.find(x=>x.id===made.body.transfer.id),axis=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448',from:'2098-04-01',to:'2098-04-01'}}).body.entries.find(x=>x.id===made.body.transfer.id);assert.equal(velocity.debit,12345);assert.equal(axis.credit,12345);assert.equal(velocity.id,axis.id);});

test('Velocity remittance clears linked COD orders and auto-matches the Axis payout by UTR',()=>{
  const ordersFile=path.join(tempDir,'orders.json'),remittanceFile=path.join(tempDir,'velocity_remittance.json'),expenseFile=path.join(tempDir,'expenses.json'),ordersBefore=fs.existsSync(ordersFile)?fs.readFileSync(ordersFile,'utf8'):null,expenseBefore=fs.readFileSync(expenseFile,'utf8');
  fs.writeFileSync(ordersFile,JSON.stringify({orders:{v1:{id:'v1',name:'#V1',orderNumber:9001,createdAt:'2098-06-01T10:00:00Z',channel:'Website',financialStatus:'paid',paymentGateways:['Cash on Delivery (COD)'],total:1500,refundAmount:0,fulfillments:[{tracking_number:'AWB-V1'}]},v2:{id:'v2',name:'#V2',orderNumber:9002,createdAt:'2098-06-01T11:00:00Z',channel:'Website',financialStatus:'paid',paymentGateways:['Cash on Delivery (COD)'],total:1100,refundAmount:0,fulfillments:[{tracking_number:'AWB-V2'}]}}}));
  fs.writeFileSync(remittanceFile,JSON.stringify({entries:[{awb:'AWB-V1',amount:1400,date:'02-06-2098',utr:'VEL-UTR-2447',status:'settled',orderId:'v1'},{awb:'AWB-V2',amount:1047,date:'02-06-2098',utr:'VEL-UTR-2447',status:'settled',orderId:'v2'}]}));
  const velocity=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Velocity',from:'2098-06-01',to:'2098-06-02'}}).body.entries,axis=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448',from:'2098-06-02',to:'2098-06-02'}}).body.entries,payout=axis.find(x=>x.kind==='velocity_payout');
  assert.equal(velocity.filter(x=>x.kind==='sale').reduce((sum,x)=>sum+x.credit,0),2600);assert.equal(velocity.find(x=>x.kind==='velocity_settlement').debit,2447);assert.equal(velocity.find(x=>x.kind==='velocity_charge').debit,153);assert.equal(payout.credit,2447);assert.equal(payout.reference,'VEL-UTR-2447');
  const stored=JSON.parse(expenseBefore),draftId='BRD-VELOCITY-AUTO';stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[draftId]={id:draftId,account:'Axis Bank 3448',nature:'SANKI',transactions:[{date:'2098-06-02',description:'NEFT WHITE WIZARD TECHNOLOGIES',reference:'VEL-UTR-2447',debit:0,credit:2447,balance:2447}],summary:{from:'2098-06-02',to:'2098-06-02',openingBalance:0,closingBalance:2447,totalDebits:0,totalCredits:2447,validated:true},resolutions:{},matchingPolicy:'strict_identity_v3',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId,account:'Axis Bank 3448'}}).body,row=view.rows.find(x=>x.bank&&x.bank.reference==='VEL-UTR-2447');assert.equal(row.status,'matched',JSON.stringify({row,candidates:(view.linkCandidates||[]).filter(x=>x.id===payout.id),payout}));assert.equal(row.app.id,payout.id);
  if(ordersBefore===null)fs.rmSync(ordersFile,{force:true});else fs.writeFileSync(ordersFile,ordersBefore);fs.writeFileSync(expenseFile,expenseBefore);fs.rmSync(remittanceFile,{force:true});
});

test('Velocity settlement-only report creates Axis payouts without AWB or Shopify order columns',()=>{
  const remittanceFile=path.join(tempDir,'velocity_remittance.json'),expenseFile=path.join(tempDir,'expenses.json'),expenseBefore=fs.readFileSync(expenseFile,'utf8');
  fs.writeFileSync(remittanceFile,JSON.stringify({entries:[{settlementId:'CODPZUPF00128',amount:2447,date:'2026-09-07',utr:'IN22625011513083',status:'settled'},{settlementId:'CODFQ9RWVAW0G',amount:2447,date:'2026-09-11',utr:'IN22625415951306',status:'settled'}]}));
  const axis=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448',from:'2026-09-07',to:'2026-09-11'}}).body.entries.filter(x=>x.kind==='velocity_payout');
  assert.deepEqual(axis.map(x=>[x.date,x.credit,x.reference,x.description]),[['2026-09-11',2447,'IN22625415951306','Velocity COD payout · 0 Shopify order(s)'],['2026-09-07',2447,'IN22625011513083','Velocity COD payout · 0 Shopify order(s)']]);
  fs.writeFileSync(expenseFile,expenseBefore);fs.rmSync(remittanceFile,{force:true});
});

test('bank review exposes multi-entry linking directly for unmatched debits',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/openBankAssignment\(\\'\'\+x\.id\+\'\\',\\'multiple\\'\).*Link multiple (?:existing )?entries/);assert.match(html,/payload\.action=kind==='multiple'\?'link_multiple_existing'/);});

test('one ledger payment can reconcile against multiple bank transactions and undo as one group',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='ICICI Bank 0993',id='BRD-MULTI-BANK',date='2098-04-01';
  stored.expenses['EX-MULTI-BANK']={id:'EX-MULTI-BANK',date,nature:'PERSONAL',status:'paid',approvedAt:date+'T10:00:00Z',vendor:'Electrician Lift Fix',particulars:'Lift repair',amount:5000,paidAmount:5000,payments:[{id:'PAY-001',date,amount:5000,account}]};
  stored.bankReconciliationDrafts[id]={id,account,nature:'PERSONAL',transactions:[{date,description:'MAHESH payment part one',reference:'BANK-2000',debit:2000,credit:0,balance:-2000},{date,description:'MAHESH payment part two',reference:'BANK-3000',debit:3000,credit:0,balance:-5000}],summary:{from:date,to:date,openingBalance:0,closingBalance:-5000,totalDebits:5000,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'strict_identity_v2',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));let view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}}).body,appRow=view.rows.find(x=>x.app&&x.app.id==='EX-MULTI-BANK/PAY-001');assert.equal(appRow.status,'missing_in_bank');
  let out=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:appRow.id,action:'link_multiple_bank_entries',appId:'EX-MULTI-BANK/PAY-001',bankRowIds:['bank-0','bank-1'],reason:'Paid in two bank transactions'}});assert.equal(out.status,200,JSON.stringify(out.body));assert.equal(out.body.rows.filter(x=>x.resolution&&x.resolution.action==='link_multiple_bank_entries').length,2);assert.equal(out.body.rows.filter(x=>x.app&&x.app.id==='EX-MULTI-BANK/PAY-001').length,1);
  out=invoke('POST','/api/expenses/bank-statements/undo',{role:'owner',body:{draftId:id,rowId:'bank-1'}});assert.equal(out.status,200,JSON.stringify(out.body));assert.equal(out.body.rows.filter(x=>x.resolution&&x.resolution.action==='link_multiple_bank_entries').length,0);assert.ok(out.body.rows.some(x=>x.status==='missing_in_bank'&&x.app&&x.app.id==='EX-MULTI-BANK/PAY-001'));
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('one incoming ledger transfer reconciles against mixed bank credits and debits by net amount',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='IndusInd Bank 8181',id='BRD-MIXED-BANK',date='2098-04-02';
  stored.transfers.push({id:'TR-MIXED-2129',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Prashant Axis 3645',toAccount:account,amount:2129,date,proof:'/uploads/transfer.jpg',classification:'internal_transfer',createdAt:date+'T10:00:00Z'});
  stored.bankReconciliationDrafts[id]={id,account,nature:'SANKI',transactions:[{date,description:'Credit part one',reference:'CR-1131',debit:0,credit:1131,balance:1131},{date,description:'Bank deduction',reference:'DR-2',debit:2,credit:0,balance:1129},{date,description:'Credit part two',reference:'CR-1000',debit:0,credit:1000,balance:2129}],summary:{from:date,to:date,openingBalance:0,closingBalance:2129,totalDebits:2,totalCredits:2131,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}}).body,appRow=view.rows.find(x=>x.app&&x.app.id==='TR-MIXED-2129');assert.equal(appRow.status,'missing_in_bank');
  const out=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:appRow.id,action:'link_multiple_bank_entries',appId:'TR-MIXED-2129',bankRowIds:['bank-0','bank-1','bank-2'],reason:'₹1,131 + ₹1,000 − ₹2 equals the ₹2,129 transfer'}});assert.equal(out.status,200,JSON.stringify(out.body));assert.equal(out.body.rows.filter(x=>x.resolution&&x.resolution.action==='link_multiple_bank_entries').length,3);assert.equal(out.body.unresolved,0);
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('bank review offers one-ledger-to-multiple-bank matching',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/Match with multiple bank transactions/);assert.match(html,/action:'link_multiple_bank_entries'/);assert.match(html,/selectedOptions/);assert.match(html,/function bankReconNet/);assert.match(html,/Net = money in minus money out/);});

test('posted salary advances remain searchable and reconcilable across a nearby statement boundary',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),salaryFile=path.join(tempDir,'salary.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),salaryBaseline=fs.existsSync(salaryFile)?fs.readFileSync(salaryFile):null,account='Axis Bank 3448',id='BRD-SALARY-ADVANCE';
  fs.writeFileSync(salaryFile,JSON.stringify({employees:{E1:{id:'E1',name:'PRASHANT'}},advances:{'ADV-00030':{id:'ADV-00030',empId:'E1',employeeName:'PRASHANT',amount:10000,date:'2098-04-30',account,proof:'/uploads/advance.jpg',reference:'ADV-00030',note:'Approved employee advance',active:true,createdAt:'2098-04-30T10:00:00Z'}},salaryPayments:[]}));
  stored.bankReconciliationDrafts[id]={id,account,nature:'SANKI',transactions:[{date:'2098-05-02',description:'INB IFT BHARAT SAMAST GARMENTS PARTY TRAN',reference:'BANK-ADV-10000',debit:10000,credit:0,balance:-10000}],summary:{from:'2098-05-02',to:'2098-05-02',openingBalance:0,closingBalance:-10000,totalDebits:10000,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'strict_identity_v2',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  let view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}}).body,candidate=view.linkCandidates.find(x=>x.id==='ADV-00030');assert.ok(candidate);assert.equal(candidate.reference,'ADV-00030');assert.equal(candidate.proof,'/uploads/advance.jpg');assert.match(candidate.description,/PRASHANT/);
  const linked=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:'bank-0',action:'link_existing',appId:'ADV-00030',reason:'Matched posted salary advance'}});assert.equal(linked.status,200,JSON.stringify(linked.body));assert.equal(linked.body.rows.find(x=>x.id==='bank-0').status,'resolved');assert.equal(linked.body.rows.find(x=>x.id==='bank-0').app.id,'ADV-00030');
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));if(salaryBaseline)fs.writeFileSync(salaryFile,salaryBaseline);else fs.rmSync(salaryFile,{force:true});
});

test('reconciliation search includes nearby posted salary and incoming account movements',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8'),source=fs.readFileSync(path.join(__dirname,'..','modules','expenses.js'),'utf8');assert.match(html,/bankReconView&&bankReconView\.linkCandidates/);assert.match(source,/category:'Employee salary advance'/);assert.match(source,/category:'Salary payment'/);assert.match(source,/candidateFrom=shiftDate\(draft\.summary\.from,-7\)/);});

test('unmatched reconciliation rows are grouped into chronological date blocks',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8'),source=fs.readFileSync(path.join(__dirname,'..','modules','expenses.js'),'utf8');assert.match(html,/dateLabel\+' — unmatched entries'/);assert.match(html,/x\.status==='missing_in_app'\|\|x\.status==='missing_in_bank'/);assert.match(source,/if\(gx===2\)return rowDate\(x\)\.localeCompare\(rowDate\(y\)\)/);assert.match(source,/rowSequence\(x\)-rowSequence\(y\)/);assert.match(source,/missing_in_app:2,missing_in_bank:2/);});

test('expanding account trails cannot destroy or hide the universal reconciliation panel',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8'),trail=html.slice(html.indexOf('window.loadMoneyTrail='),html.indexOf('window.deleteTransfer='));assert.doesNotMatch(trail,/appendChild\(recon\)/);assert.match(trail,/Upload or reconcile statement/);assert.match(html,/if\(recon\).*recon\.style\.display=reconcileEligible&&!isPaytmClearing\?'block':'none'/);assert.ok(html.indexOf('id="ledgerRecon"')<html.indexOf('id="ledgerTable"'));assert.match(html,/\(el\('ledgerRecon'\)\|\|el\('lg_account'\)\)\.scrollIntoView/);});

test('strict matching suggests a unique generic IndusInd credit against an existing incoming transfer',t=>{
  const file=path.join(tempDir,'expenses.json'),original=fs.existsSync(file)?fs.readFileSync(file,'utf8'):null;
  t.after(()=>original===null?fs.rmSync(file,{force:true}):fs.writeFileSync(file,original));
  const store=original===null?{}:JSON.parse(original),account='IndusInd Bank 8181',date='2098-12-23',draftId='BRD-INDUSIND-SUGGEST',transferId='TR-40001';
  const reference='66481768584',bank={date,description:'Credit-Transfer From IndusInd Account/'+reference+' 2',reference,credit:50000,debit:0,balance:50000};
  const transfer={id:transferId,nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Arshpreet Cash',toAccount:account,date,amount:50000};
  store.oneTimeMigrations={...store.oneTimeMigrations,'auto-match-balanced-same-date-amount-groups-v1':{appliedAt:date}};
  store.transfers=[transfer];
  const draft={id:draftId,account,nature:'SANKI',transactions:[bank],summary:{from:date,to:date,openingBalance:0,closingBalance:50000,totalCredits:50000,totalDebits:0,validated:true},resolutions:{},matchingPolicy:'strict_identity_v3',expiresAt:'2099-01-01T00:00:00.000Z'};
  store.bankReconciliationDrafts={[draftId]:draft};
  const preview=()=>{fs.writeFileSync(file,JSON.stringify(store));return invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId,account:draft.account}}).body;};
  const first=preview(),suggestion=first.rows.find(row=>row.bank);
  assert.equal(suggestion.status,'possible_match');
  assert.equal(suggestion.app.id,transferId);
  assert.match(suggestion.matchExplanation,/confirm against the transfer proof/);
  assert.equal(first.rows.some(row=>row.status==='missing_in_bank'&&row.app?.id===transferId),false);
  const decision=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId,rowId:suggestion.id,action:'accept_match',reason:'Verified original transfer proof and bank reference'}});
  assert.equal(decision.status,200,JSON.stringify(decision.body));
  const saved=JSON.parse(fs.readFileSync(file,'utf8'));
  assert.equal(saved.bankReconciliationDrafts[draftId].resolutions[suggestion.id].appId,transferId);
  assert.deepEqual(saved.transfers,[transfer]);

  store.transfers.push({...transfer,id:'TR-40002'});
  assert.equal(preview().rows.find(row=>row.bank).status,'missing_in_app','an equal-amount competing transfer requires separate review');
  store.transfers.pop();

  transfer.bankReference='OTHER-REFERENCE';
  assert.equal(preview().rows.find(row=>row.bank).status,'missing_in_app','an existing different reference cannot be replaced by the amount');
  transfer.bankReference=reference;
  assert.equal(preview().rows.find(row=>row.bank).status,'matched','the exact bank reference permits automatic matching');

  transfer.bankReference='';
  transfer.toAccount=draft.account='IndusInd Bank 7883';
  transfer.toNature=draft.nature='SAMAST';
  draft.transactionOwnership={'bank-0':{nature:'SANKI',reason:'Manually reviewed'}};
  const held=preview().rows.find(row=>row.bank);
  assert.equal(held.status,'possible_match','a legacy reporting tag must not hide a valid transfer suggestion');
  assert.equal(held.app.id,transferId);
  assert.equal(held.ownershipCandidateSuppressed,undefined);
  const confirmed=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId,rowId:held.id,action:'accept_match',reason:'Verified existing transfer proof'}});
  assert.equal(confirmed.status,200,JSON.stringify(confirmed.body));
  assert.equal(confirmed.body.rows.find(row=>row.bank).entityTag.sourceConflict,false);
  assert.deepEqual(JSON.parse(fs.readFileSync(file,'utf8')).transfers,[transfer]);
});

test('balanced policy auto-matches unique exact date amount and direction despite different narration',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='ICICI Bank 0993',date='2098-03-01';
  stored.expenses['EX-ZOMATO-UNIQUE']={id:'EX-ZOMATO-UNIQUE',date,nature:'PERSONAL',status:'paid',approvedAt:date+'T10:00:00Z',vendor:'Onl UPI',particulars:'Meal',amount:571.17,paidAmount:571.17,payments:[{id:'PAY-001',date,amount:571.17,account}]};
  stored.bankReconciliationDrafts['BRD-BALANCED-UNIQUE']={id:'BRD-BALANCED-UNIQUE',account,nature:'PERSONAL',transactions:[{date,description:'Zomato Online UPI merchant payment',reference:'209347145867',debit:571.17,credit:0,balance:100}],summary:{from:date,to:date,openingBalance:671.17,closingBalance:100,totalDebits:571.17,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:'BRD-BALANCED-UNIQUE',account}}).body,row=view.rows.find(x=>x.bank);
  assert.equal(row.status,'matched');assert.equal(row.app.id,'EX-ZOMATO-UNIQUE/PAY-001');assert.match(row.matchExplanation,/unique same-date amount and direction/);
  assert.equal(invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:'BRD-BALANCED-UNIQUE',rowId:row.id,action:'unmatch_suggestion'}}).status,400,'an unmatch reason is mandatory');
  const unmatched=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:'BRD-BALANCED-UNIQUE',rowId:row.id,action:'unmatch_suggestion',reason:'Different real-world transactions'}});assert.equal(unmatched.status,200,JSON.stringify(unmatched.body));assert.ok(unmatched.body.rows.some(x=>x.id===row.id&&x.status==='missing_in_app'&&!x.app));assert.ok(unmatched.body.rows.some(x=>x.status==='missing_in_bank'&&x.app&&x.app.id==='EX-ZOMATO-UNIQUE/PAY-001'&&!x.bank));
  const saved=JSON.parse(fs.readFileSync(expenseFile,'utf8')).bankReconciliationDrafts['BRD-BALANCED-UNIQUE'];assert.equal(saved.matchingExclusions[row.id].appId,'EX-ZOMATO-UNIQUE/PAY-001');assert.equal(saved.matchingExclusions[row.id].reason,'Different real-world transactions');fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('a confirmed match can be directly unmatched and its temporary bank-date link is removed',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='ICICI Bank 0993',date='2098-03-04',draftId='BRD-UNMATCH-CONFIRMED',appId='EX-UNMATCH-CONFIRMED/PAY-001';
  stored.expenses['EX-UNMATCH-CONFIRMED']={id:'EX-UNMATCH-CONFIRMED',date,nature:'PERSONAL',status:'paid',approvedAt:date+'T10:00:00Z',vendor:'Sample vendor',particulars:'Sample purchase',amount:321.45,paidAmount:321.45,payments:[{id:'PAY-001',date,amount:321.45,account}]};
  stored.bankReconciliationDrafts[draftId]={id:draftId,account,nature:'PERSONAL',transactions:[{date,description:'Different merchant payment',reference:'REF-32145',debit:321.45,credit:0,balance:100}],summary:{from:date,to:date,openingBalance:421.45,closingBalance:100,totalDebits:321.45,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));const preview=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId,account}}).body,row=preview.rows.find(x=>x.bank&&x.app&&x.app.id===appId);assert.equal(row.status,'matched');
  const confirmed=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId,rowId:row.id,action:'accept_match',reason:'Initially confirmed'}});assert.equal(confirmed.status,200,JSON.stringify(confirmed.body));assert.equal(confirmed.body.rows.find(x=>x.id===row.id).status,'resolved');assert.ok(JSON.parse(fs.readFileSync(expenseFile,'utf8')).bankDateOverrides[appId]);
  const unmatched=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId,rowId:row.id,action:'unmatch_suggestion',reason:'Confirmed against the wrong merchant'}});assert.equal(unmatched.status,200,JSON.stringify(unmatched.body));assert.ok(unmatched.body.rows.some(x=>x.id===row.id&&x.status==='missing_in_app'&&!x.app));assert.ok(unmatched.body.rows.some(x=>x.status==='missing_in_bank'&&x.app&&x.app.id===appId&&!x.bank));assert.equal(JSON.parse(fs.readFileSync(expenseFile,'utf8')).bankDateOverrides[appId],undefined);fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('balanced policy auto-matches equal-count duplicate groups in stable order',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='ICICI Bank 0993',date='2098-03-02';
  stored.transfers.push({id:'TR-DUP-1',nature:'PERSONAL',fromNature:'SANKI',toNature:'PERSONAL',fromAccount:'IndusInd Bank 7883',toAccount:account,amount:5000,date,createdAt:date+'T09:00:00Z'},{id:'TR-DUP-2',nature:'PERSONAL',fromNature:'SANKI',toNature:'PERSONAL',fromAccount:'IndusInd Bank 7883',toAccount:account,amount:5000,date,createdAt:date+'T10:00:00Z'});
  stored.bankReconciliationDrafts['BRD-BALANCED-DUP']={id:'BRD-BALANCED-DUP',account,nature:'PERSONAL',transactions:[{date,description:'GAGAN LAMB UPI first',reference:'REF-DUP-1',debit:0,credit:5000,balance:5000},{date,description:'GAGAN LAMB UPI second',reference:'REF-DUP-2',debit:0,credit:5000,balance:10000}],summary:{from:date,to:date,openingBalance:0,closingBalance:10000,totalDebits:0,totalCredits:10000,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:'BRD-BALANCED-DUP',account}}).body,matched=view.rows.filter(x=>x.status==='matched');
  assert.equal(matched.length,2);assert.deepEqual(matched.sort((a,b)=>a.id.localeCompare(b.id)).map(x=>x.app.id),['TR-DUP-1','TR-DUP-2']);assert.ok(matched.every(x=>/balanced duplicate group: 2 bank and 2 ledger entries/.test(x.matchExplanation)));fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('balanced policy does not auto-match a duplicate group when counts differ',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='ICICI Bank 0993',date='2098-03-03';
  stored.transfers.push({id:'TR-DUP-ONLY',nature:'PERSONAL',fromNature:'SANKI',toNature:'PERSONAL',fromAccount:'IndusInd Bank 7883',toAccount:account,amount:5000,date});
  stored.bankReconciliationDrafts['BRD-UNBALANCED-DUP']={id:'BRD-UNBALANCED-DUP',account,nature:'PERSONAL',transactions:[{date,description:'Incoming transfer one',reference:'BANK-A',debit:0,credit:5000,balance:5000},{date,description:'Incoming transfer two',reference:'BANK-B',debit:0,credit:5000,balance:10000}],summary:{from:date,to:date,openingBalance:0,closingBalance:10000,totalDebits:0,totalCredits:10000,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:'BRD-UNBALANCED-DUP',account}}).body;
  assert.equal(view.summary.matched||0,0);assert.equal(view.rows.filter(x=>x.status==='missing_in_app').length+view.rows.filter(x=>x.status==='possible_match').length,2);fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('bank reconciliation provides a searchable selectable ledger-entry picker',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/id="brAppSearch"[^>]+Search by amount, expense\/payment reference, vendor, narration or date/);assert.match(html,/id="brAppCandidates"/);assert.match(html,/toggleBankAppCandidate/);assert.match(html,/selected · /);assert.match(html,/Difference /);});

test('bank interest has a valid category and is suggested from statement narration',()=>{const config=invoke('GET','/api/expenses/config',{role:'owner'}).body,html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.ok(config.ledgers.some(x=>x.name==='Bank Interest Paid'));assert.match(html,/suggestedLedger=.*Bank Interest Paid/);assert.match(html,/\\bint\\\.\?\\s\*c\\b/);});

test('one ledger movement cannot be selected twice in the same reconciliation',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='Prashant Axis 3645',id='BRD-NO-DOUBLE-LINK',date='2026-09-01';
  stored.expenses['EX-NO-DOUBLE-A']={id:'EX-NO-DOUBLE-A',date,nature:'SANKI',status:'paid',approvedAt:date+'T10:00:00Z',vendor:'Alok',amount:600,paidAmount:600,payments:[{id:'PAY-001',date,amount:600,account}]};stored.expenses['EX-NO-DOUBLE-B']={id:'EX-NO-DOUBLE-B',date,nature:'SANKI',status:'paid',approvedAt:date+'T10:00:00Z',vendor:'Alok',amount:600,paidAmount:600,payments:[{id:'PAY-001',date,amount:600,account}]};
  stored.bankReconciliationDrafts[id]={id,account,nature:'SANKI',transactions:[{date,description:'Combined payment',reference:'BANK-1200',debit:1200,credit:0,balance:-1200},{date,description:'Wrong mismatch suggestion',reference:'BANK-610',debit:610,credit:0,balance:-1810}],summary:{from:date,to:date,openingBalance:0,closingBalance:-1810,totalDebits:1810,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'strict_identity_v2',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const first=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',body:{draftId:id,rowId:'bank-0',action:'link_multiple_existing',appIds:['EX-NO-DOUBLE-A/PAY-001','EX-NO-DOUBLE-B/PAY-001'],reason:'Combined vendor payment'}});assert.equal(first.status,200,JSON.stringify(first.body));
  const reused=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',body:{draftId:id,rowId:'bank-1',action:'link_multiple_existing',appIds:['EX-NO-DOUBLE-A/PAY-001'],reason:'Try duplicate link'}});assert.equal(reused.status,409);assert.match(reused.body.error,/already matched or resolved/);fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('Prashant admin can create a bank-confirmed transfer to Paytm clearing',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),id='BRD-ADMIN-PAYTM',account='Prashant Axis 3645';
  stored.bankReconciliationDrafts[id]={id,account,nature:'SANKI',transactions:[{date:'2026-09-01',description:'Paytm load',reference:'PAYTM-LOAD',debit:20000,credit:0,balance:-20000}],summary:{from:'2026-09-01',to:'2026-09-01',openingBalance:0,closingBalance:-20000,totalDebits:20000,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const result=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',body:{draftId:id,rowId:'bank-0',action:'create_internal_transfer',otherAccount:'Paytm Settlement Clearing',reason:'Cash routed through Paytm'}});assert.equal(result.status,200,JSON.stringify(result.body));
  const resolved=JSON.parse(fs.readFileSync(expenseFile,'utf8')).bankReconciliationDrafts[id].resolutions['bank-0'];assert.equal(resolved.otherAccount,'Paytm Settlement Clearing');fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('reconciliation supports multiple links, rounding, and reusable vendor advances',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='Prashant Axis 3645',paid=(id,date,vendor,amount)=>({id,date,nature:'SANKI',status:'paid',approvedAt:date+'T10:00:00Z',vendor,particulars:vendor,amount,paidAmount:amount,payments:[{id:'PAY-001',date,amount,account}]});
  stored.expenses['EX-MULTI-A']=paid('EX-MULTI-A','2026-09-01','Alok',600);stored.expenses['EX-MULTI-B']=paid('EX-MULTI-B','2026-09-01','Alok',600);stored.expenses['EX-ROUND']=paid('EX-ROUND','2026-09-02','Recharge',652);stored.expenses['EX-ADV-BASE']=paid('EX-ADV-BASE','2026-09-03','Kalu',200);stored.expenses['EX-ADV-NEXT']={id:'EX-ADV-NEXT',date:'2026-09-04',nature:'SANKI',status:'approved',approvedAt:'2026-09-04T10:00:00Z',vendor:'Kalu',particulars:'Fruit',amount:100,paidAmount:0,payments:[]};
  // Keep explicit rounding outside the new inclusive ₹1 bank-authority rule.
  const drafts=[['BRD-MULTI',1200,'2026-09-01'],['BRD-ROUND',650.90,'2026-09-02'],['BRD-ADV',418,'2026-09-03']];stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};drafts.forEach(([id,debit,date])=>{stored.bankReconciliationDrafts[id]={id,account,nature:'SANKI',transactions:[{date,description:'Official bank debit',reference:id,debit,credit:0,balance:-debit}],summary:{from:date,to:date,openingBalance:0,closingBalance:-debit,totalDebits:debit,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'strict_identity_v2',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};});fs.writeFileSync(expenseFile,JSON.stringify(stored));
  let out=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',body:{draftId:'BRD-MULTI',rowId:'bank-0',action:'link_multiple_existing',appIds:['EX-MULTI-A/PAY-001','EX-MULTI-B/PAY-001'],reason:'One payment covers two expenses'}});assert.equal(out.status,200,JSON.stringify(out.body));assert.equal(out.body.rows.find(x=>x.id==='bank-0').resolution.appIds.length,2);
  out=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',body:{draftId:'BRD-ROUND',rowId:'bank-0',action:'link_with_rounding',appIds:['EX-ROUND/PAY-001'],reason:'Reviewed separate rounding allocation of one rupee ten paise'}});assert.equal(out.status,200,JSON.stringify(out.body));assert.equal(out.body.rows.find(x=>x.id==='bank-0').resolution.roundingAmount,1.10);
  out=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',body:{draftId:'BRD-ADV',rowId:'bank-0',action:'vendor_advance_split',appIds:['EX-ADV-BASE/PAY-001'],vendor:'Kalu',advanceAmount:218,advanceExpenseIds:['EX-ADV-NEXT'],reason:'Overpayment retained by vendor'}});assert.equal(out.status,200,JSON.stringify(out.body));
  const snapshot=JSON.parse(fs.readFileSync(expenseFile,'utf8'));
  retainFinalizedFixtureRows(snapshot.bankReconciliationDrafts['BRD-ROUND']);retainFinalizedFixtureRows(snapshot.bankReconciliationDrafts['BRD-ADV']);
  applyFinalizedCompositeLinks(snapshot.bankReconciliationDrafts['BRD-ROUND'],'prashant');applyFinalizedCompositeLinks(snapshot.bankReconciliationDrafts['BRD-ADV'],'prashant');const after=JSON.parse(fs.readFileSync(expenseFile,'utf8')),advance=after.vendorAdvances.find(x=>x.reconciliationDraft==='BRD-ADV');assert.equal(after.adjustments.find(x=>x.reconciliationDraft==='BRD-ROUND').amount,1.10);assert.equal(advance.amount,218);assert.equal(advance.remainingAmount,118);assert.equal(after.expenses['EX-ADV-NEXT'].paidAmount,100);fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('amount-mismatch rows can correct an editable ledger entry with an audit trail',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),now=new Date().toISOString();
  stored.transfers=stored.transfers||[];stored.transfers.push({id:'TR-AMOUNT-FIX',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Axis Bank 3448',toAccount:'Prashant Axis 3645',amount:2500,date:'2026-08-29',proof:'/proof.jpg'});
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts['BRD-AMOUNT-FIX']={id:'BRD-AMOUNT-FIX',account:'Axis Bank 3448',nature:'SANKI',transactions:[{date:'2026-08-29',description:'Transfer to Prashant',reference:'TR-AMOUNT-FIX',debit:2504.90,credit:0,balance:1000}],summary:{from:'2026-08-29',to:'2026-08-29',openingBalance:3504.90,closingBalance:1000,totalDebits:2504.90,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',createdAt:now,createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const before=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'admin',body:{draftId:'BRD-AMOUNT-FIX',account:'Axis Bank 3448'}});assert.ok(before.body.rows.some(x=>x.status==='amount_mismatch'&&x.app&&x.app.id==='TR-AMOUNT-FIX'));
  assert.equal(invoke('POST','/api/expenses/bank-statements/correct-ledger-entry',{role:'admin',body:{draftId:'BRD-AMOUNT-FIX',rowId:'bank-0',amount:2504.90}}).status,400);
  const corrected=invoke('POST','/api/expenses/bank-statements/correct-ledger-entry',{role:'admin',body:{draftId:'BRD-AMOUNT-FIX',rowId:'bank-0',amount:2504.90,reason:'Bank amount is authoritative'}});assert.equal(corrected.status,200,JSON.stringify(corrected.body));assert.ok(corrected.body.rows.some(x=>x.status==='matched'&&x.app&&x.app.id==='TR-AMOUNT-FIX'));
  const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(after.transfers.find(x=>x.id==='TR-AMOUNT-FIX').amount,2504.90);assert.ok((after.auditLog||[]).some(x=>x.action==='BANK_RECONCILIATION_LEDGER_AMOUNT_CORRECTED'&&x.subjectId==='TR-AMOUNT-FIX'));
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('unrelated bank and app amounts remain separate missing entries',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),now=new Date().toISOString(),account='Prashant Axis 3645';
  stored.receipts=stored.receipts||[];stored.receipts.push({id:'RCPT-UNRELATED-CREDIT',nature:'SANKI',account,date:'2026-09-30',source:'Transfer from Axis Bank 3448',amount:2247});
  stored.adjustments=stored.adjustments||[];stored.adjustments.push({id:'ADJ-UNRELATED-DEBIT',nature:'SANKI',account,date:'2026-09-30',note:'Manish agencies',amount:-332});
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts['BRD-UNRELATED']={id:'BRD-UNRELATED',account,nature:'SANKI',transactions:[
    {date:'2026-09-30',description:'SANJAN SI UPI',reference:'660007395196',debit:0,credit:2000,balance:2000},
    {date:'2026-09-30',description:'CHANDER PRAKASH UPI',reference:'623409923274',debit:6090,credit:0,balance:-4090}
  ],summary:{from:'2026-09-30',to:'2026-09-30',openingBalance:0,closingBalance:-4090,totalDebits:6090,totalCredits:2000,validated:true},resolutions:{},temporaryFile:'',createdAt:now,createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'admin',body:{draftId:'BRD-UNRELATED',account}}).body;
  assert.equal(view.summary.amount_mismatch||0,0);
  assert.equal(view.summary.missing_in_app,2);
  assert.equal(view.summary.missing_in_bank,2);
  assert.ok(view.rows.filter(x=>x.status==='missing_in_app').every(x=>x.bank&&!x.app));
  assert.ok(view.rows.filter(x=>x.status==='missing_in_bank').every(x=>x.app&&!x.bank));
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('same or nearby amounts never pair automatically when date or meaningful narration differs',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='Prashant Axis 3645';
  stored.expenses['EX-STRICT-ALOK']={id:'EX-STRICT-ALOK',date:'2026-08-24',nature:'SANKI',status:'paid',vendor:'Alok Kumar',particulars:'Vendor payment',amount:600,paidAmount:600,approvedAt:'2026-08-24T10:00:00Z',payments:[{id:'PAY-001',date:'2026-08-24',amount:600,account}]};
  stored.expenses['EX-STRICT-FNP']={id:'EX-STRICT-FNP',date:'2026-08-26',nature:'SANKI',status:'paid',vendor:'FNP',particulars:'Flowers',amount:100,paidAmount:100,approvedAt:'2026-08-26T10:00:00Z',payments:[{id:'PAY-001',date:'2026-08-26',amount:100,account}]};
  stored.expenses['EX-STRICT-REIM']={id:'EX-STRICT-REIM',date:'2026-08-27',nature:'SANKI',status:'paid',vendor:'Local vendor',claimant:'shivam',particulars:'Reimbursement',amount:20,paidAmount:20,approvedAt:'2026-08-27T10:00:00Z',reimbursementPayments:[{id:'REIM-001',date:'2026-08-27',amount:20,account}]};
  stored.bankReconciliationDrafts['BRD-STRICT-MATCH']={id:'BRD-STRICT-MATCH',account,nature:'SANKI',transactions:[
    {date:'2026-08-22',description:'UPI payment to Shivam Kumar',reference:'623437186160',debit:610,credit:0,balance:1000},
    {date:'2026-08-28',description:'UPI payment to Tushar Kumar',reference:'624022552635',debit:100,credit:0,balance:900},
    {date:'2026-08-28',description:'UPI payment to Ranjit Kumar',reference:'624078183564',debit:20,credit:0,balance:880}
  ],summary:{from:'2026-08-22',to:'2026-08-28',openingBalance:1490,closingBalance:880,totalDebits:730,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'strict_identity_v2',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'admin',body:{draftId:'BRD-STRICT-MATCH',account}}).body;
  assert.equal(view.summary.matched||0,0);assert.equal(view.summary.possible_match||0,0);assert.equal(view.summary.amount_mismatch||0,0);assert.equal(view.summary.missing_in_app,3);assert.ok(view.rows.filter(x=>x.status==='missing_in_bank').some(x=>x.app&&x.app.id==='EX-STRICT-ALOK/PAY-001'));assert.ok(view.rows.filter(x=>x.status==='missing_in_bank').some(x=>x.app&&x.app.id==='EX-STRICT-FNP/PAY-001'));assert.ok(view.rows.filter(x=>x.status==='missing_in_bank').some(x=>x.app&&x.app.id==='EX-STRICT-REIM/REIM-001'));
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('three owner-confirmed false matches are isolated without changing active draft decisions',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),key='preserve-axis-3645-progress-and-separate-three-false-matches',account='Prashant Axis 3645';
  delete stored.oneTimeMigrations[key];
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};
  const savedResolution={action:'exclude',reason:'Previously reviewed by owner',remark:'Keep this completed decision',resolvedBy:'prashant',resolvedAt:'2026-08-29T10:00:00.000Z'};
  stored.bankReconciliationDrafts['BRD-PRESERVE-PROGRESS']={id:'BRD-PRESERVE-PROGRESS',account,nature:'SANKI',transactions:[
    {date:'2026-08-22',description:'UPI payment to Shivam Kumar',reference:'623437186160',debit:610,credit:0,balance:1000},
    {date:'2026-08-28',description:'UPI payment to Tushar Kumar',reference:'624022552635',debit:100,credit:0,balance:900},
    {date:'2026-08-28',description:'UPI payment to Ranjit Kumar',reference:'624078183564',debit:20,credit:0,balance:880},
    {date:'2026-08-28',description:'Unrelated reviewed row',reference:'KEEP-RESOLUTION',debit:50,credit:0,balance:830}
  ],summary:{from:'2026-08-22',to:'2026-08-28',openingBalance:1440,closingBalance:830,totalDebits:780,totalCredits:0,validated:true},resolutions:{'bank-3':savedResolution},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));invoke('GET','/api/expenses/config',{role:'owner'});
  const corrected=JSON.parse(fs.readFileSync(expenseFile,'utf8')),draft=corrected.bankReconciliationDrafts['BRD-PRESERVE-PROGRESS'];
  assert.deepEqual(draft.resolutions['bank-3'],savedResolution);assert.deepEqual(Object.keys(draft.matchingExclusions).sort(),['bank-0','bank-1','bank-2']);assert.equal(draft.matchingPolicy,undefined);assert.equal(corrected.oneTimeMigrations[key].preservedExistingResolutions,true);
  const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'admin',body:{draftId:draft.id,account}}).body;
  assert.ok(view.rows.slice(0,3).every(x=>x.status==='missing_in_app'&&x.matchingExclusion));assert.equal(view.rows.find(x=>x.id==='bank-3').status,'resolved');
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('existing FNP bank row links three existing expenses without touching other progress',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),oldKey='resolve-fnp-300-as-current-100-and-opening-payable-200',key='link-fnp-300-to-three-existing-100-expenses',account='Prashant Axis 3645';
  delete stored.oneTimeMigrations[oldKey];delete stored.oneTimeMigrations[key];['20','21','22'].forEach((day,i)=>{const id='EX-FNP-LIVE-'+day;stored.expenses[id]={id,date:'2026-08-'+day,nature:'SANKI',status:'paid',vendor:'FNP',particulars:'Flowers',amount:100,paidAmount:100,approvedAt:'2026-08-'+day+'T10:00:00Z',payments:[{id:'PAY-001',date:'2026-08-22',amount:100,account}]};});
  const savedResolution={action:'exclude',reason:'Existing completed decision',by:'prashant',at:'2026-08-29T09:00:00.000Z'};stored.bankReconciliationDrafts['BRD-FNP-LIVE']={id:'BRD-FNP-LIVE',account,nature:'SANKI',transactions:[{date:'2026-08-22',description:'Ferns n petals UPI',reference:'623499417992',debit:300,credit:0,balance:1000},{date:'2026-08-22',description:'Other row',reference:'OTHER-ROW',debit:50,credit:0,balance:950}],summary:{from:'2026-08-22',to:'2026-08-22',openingBalance:1300,closingBalance:950,totalDebits:350,totalCredits:0,validated:true},resolutions:{'bank-1':savedResolution},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));invoke('GET','/api/expenses/config',{role:'owner'});const corrected=JSON.parse(fs.readFileSync(expenseFile,'utf8')),draft=corrected.bankReconciliationDrafts['BRD-FNP-LIVE'];
  assert.deepEqual(draft.resolutions['bank-1'],savedResolution);assert.equal(draft.resolutions['bank-0'].action,'link_multiple_existing');assert.deepEqual(draft.resolutions['bank-0'].appIds,['EX-FNP-LIVE-20/PAY-001','EX-FNP-LIVE-21/PAY-001','EX-FNP-LIVE-22/PAY-001']);
  const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'admin',body:{draftId:draft.id,account}}).body;const row=view.rows.find(x=>x.id==='bank-0');assert.equal(row.status,'resolved');assert.equal(row.app.debit,300);assert.equal(row.app.linkedEntries.length,3);assert.ok(!view.rows.some(x=>x.status==='missing_in_bank'&&/^EX-FNP-LIVE-/.test(x.app&&x.app.id||'')));assert.equal(corrected.oneTimeMigrations[key].preservedOtherResolutions,true);
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('owner-confirmed FNP expenses migrate from SAMAST to SANKI with vendor history preserved',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),key='move-all-fnp-expenses-from-samast-to-sanki';
  delete stored.oneTimeMigrations[key];stored.vendorsByNature.SAMAST.fnp={name:'Fnp',notes:'Flower vendor'};delete stored.vendors.fnp;stored.expenses['EX-FNP-ENTITY-FIX']={id:'EX-FNP-ENTITY-FIX',date:'2026-08-22',nature:'SAMAST',status:'paid',vendor:'Fnp',particulars:'Flowers',ledger:'Flowers',amount:100,paidAmount:100,approvedAt:'2026-08-22T10:00:00Z',payments:[{id:'PAY-001',date:'2026-08-22',amount:100,account:'Prashant Axis 3645'}]};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  invoke('GET','/api/expenses/config',{role:'owner'});const corrected=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(corrected.expenses['EX-FNP-ENTITY-FIX'].nature,'SANKI');assert.equal(corrected.vendors.fnp.name,'FNP');assert.equal(corrected.vendorsByNature.SAMAST.fnp,undefined);assert.deepEqual(corrected.oneTimeMigrations[key].changedExpenses,['EX-FNP-ENTITY-FIX']);assert.ok(corrected.auditLog.some(x=>x.action==='EXPENSE_ENTITY_CORRECTED'&&x.subjectId==='EX-FNP-ENTITY-FIX'));
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('a missing outgoing bank row can create and link a normal paid expense',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),now=new Date().toISOString();
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts['BRD-DIRECT-EXPENSE']={id:'BRD-DIRECT-EXPENSE',account:'Axis Bank 3448',nature:'SANKI',transactions:[{date:'2026-09-02',description:'UPI PAUL MOTOR',reference:'UTR2300',debit:2300,credit:0,balance:5000}],summary:{from:'2026-09-02',to:'2026-09-02',openingBalance:7300,closingBalance:5000,totalDebits:2300,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',createdAt:now,createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const missingBill=invoke('POST','/api/expenses/bank-statements/create-expense',{role:'admin',body:{draftId:'BRD-DIRECT-EXPENSE',rowId:'bank-0',ledger:'FOOD EXPENSE',vendor:'Paul Motor',particulars:'Motor repair',remark:'Verified statement debit'}});assert.equal(missingBill.status,400);
  const made=invoke('POST','/api/expenses/bank-statements/create-expense',{role:'admin',body:{draftId:'BRD-DIRECT-EXPENSE',rowId:'bank-0',ledger:'FOOD EXPENSE',vendor:'Paul Motor',particulars:'Motor repair',bill:'printed',billPhoto:'/api/expenses/photo/paul.jpg',remark:'Verified statement debit'}});
  assert.equal(made.status,200,JSON.stringify(made.body));assert.equal(made.body.expense.status,'paid');assert.equal(made.body.expense.amount,2300);assert.equal(made.body.expense.payments[0].account,'Axis Bank 3448');assert.equal(made.body.expense.reconciliationSource.rowId,'bank-0');assert.ok(made.body.rows.some(x=>x.id==='bank-0'&&x.status==='resolved'&&x.resolution.action==='create_expense'));
  const duplicate=invoke('POST','/api/expenses/bank-statements/create-expense',{role:'admin',body:{draftId:'BRD-DIRECT-EXPENSE',rowId:'bank-0',ledger:'FOOD EXPENSE',vendor:'Paul Motor',particulars:'Duplicate',billPhoto:'/api/expenses/photo/paul.jpg',remark:'Duplicate'}});assert.notEqual(duplicate.status,200);
  const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.ok((after.auditLog||[]).some(x=>x.action==='CREATED_FROM_BANK_RECONCILIATION'&&x.subjectId===made.body.expense.id));fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('ICICI 0992 reconciliation requires and persists the Sewak Park reporting purpose',t=>{
  const expenseFile=path.join(tempDir,'expenses.json'),hadFile=fs.existsSync(expenseFile);
  if(!hadFile){const seeded=invoke('POST','/api/expenses',{role:'owner',body:{nature:'SANKI',ledger:'FOOD EXPENSE',vendor:'Test bootstrap vendor',amount:1,billPhoto:'/api/expenses/photo/bootstrap.jpg',paymentType:'Cash'}});assert.equal(seeded.status,200,JSON.stringify(seeded.body));}
  const config=invoke('GET','/api/expenses/config',{role:'owner'}).body,baseline=fs.readFileSync(expenseFile,'utf8'),stored=JSON.parse(baseline),account='ICICI Bank 0992',now=new Date().toISOString(),category=config.ledgersByNature.PERSONAL[0].name;
  t.after(()=>hadFile?fs.writeFileSync(expenseFile,baseline):fs.rmSync(expenseFile,{force:true}));
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};
  const debitDraft=(id,date,reference,amount)=>({id,account,nature:'PERSONAL',transactions:[{date,description:'0992 payment '+reference,reference,debit:amount,credit:0,balance:1000-amount}],summary:{from:date,to:date,openingBalance:1000,closingBalance:1000-amount,totalDebits:amount,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',createdAt:now,createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'});
  stored.bankReconciliationDrafts['BRD-HOTEL-OPERATING']=debitDraft('BRD-HOTEL-OPERATING','2098-08-01','HOTEL-OPERATING-0992',210);
  stored.bankReconciliationDrafts['BRD-HOTEL-PERSONAL-USE']=debitDraft('BRD-HOTEL-PERSONAL-USE','2098-08-02','HOTEL-PERSONAL-0992',220);
  stored.bankReconciliationDrafts['BRD-HOTEL-INCOME']={id:'BRD-HOTEL-INCOME',account,nature:'PERSONAL',transactions:[{date:'2098-08-03',description:'Sewak Park guest receipt',reference:'HOTEL-INCOME-0992',debit:0,credit:700,balance:700}],summary:{from:'2098-08-03',to:'2098-08-03',openingBalance:0,closingBalance:700,totalDebits:0,totalCredits:700,validated:true},resolutions:{},temporaryFile:'',createdAt:now,createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};
  stored.bankReconciliationDrafts['BRD-NON-HOTEL-INCOME']={id:'BRD-NON-HOTEL-INCOME',account:'ICICI Bank 0993',nature:'PERSONAL',transactions:[{date:'2098-08-04',description:'Unrelated personal receipt',reference:'NOT-HOTEL-INCOME',debit:0,credit:800,balance:800}],summary:{from:'2098-08-04',to:'2098-08-04',openingBalance:0,closingBalance:800,totalDebits:0,totalCredits:800,validated:true},resolutions:{},temporaryFile:'',createdAt:now,createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));

  const expenseBody=(draftId,hotelTreatment)=>({draftId,rowId:'bank-0',nature:'PERSONAL',ledger:category,vendor:'Sewak Park test vendor',particulars:'Verified 0992 payment',bill:'printed',billPhoto:'/api/expenses/photo/sewak-test.jpg',remark:'Verified against 0992 statement',...(hotelTreatment?{hotelTreatment}:{})});
  const missing=invoke('POST','/api/expenses/bank-statements/create-expense',{role:'owner',body:expenseBody('BRD-HOTEL-OPERATING')});
  assert.equal(missing.status,400);assert.match(missing.body.error,/Sewak Park Hotel operating expense or personal use/i);

  const operating=invoke('POST','/api/expenses/bank-statements/create-expense',{role:'owner',body:expenseBody('BRD-HOTEL-OPERATING','operating_expense')});
  assert.equal(operating.status,200,JSON.stringify(operating.body));
  assert.deepEqual([operating.body.expense.reportingUnit,operating.body.expense.sourceReportingUnit,operating.body.expense.reportingTreatment],['SEWAK_PARK_HOTEL','','operating_expense']);
  assert.deepEqual([operating.body.rows.find(row=>row.id==='bank-0').resolution.reportingUnit,operating.body.rows.find(row=>row.id==='bank-0').resolution.reportingTreatment],['SEWAK_PARK_HOTEL','operating_expense']);

  const personalUse=invoke('POST','/api/expenses/bank-statements/create-expense',{role:'owner',body:expenseBody('BRD-HOTEL-PERSONAL-USE','personal_use')});
  assert.equal(personalUse.status,200,JSON.stringify(personalUse.body));
  assert.deepEqual([personalUse.body.expense.reportingUnit,personalUse.body.expense.sourceReportingUnit,personalUse.body.expense.reportingTreatment],['','SEWAK_PARK_HOTEL','personal_use']);
  assert.deepEqual([personalUse.body.rows.find(row=>row.id==='bank-0').resolution.sourceReportingUnit,personalUse.body.rows.find(row=>row.id==='bank-0').resolution.reportingTreatment],['SEWAK_PARK_HOTEL','personal_use']);

  const wrongAccount=invoke('POST','/api/expenses/bank-statements/personal-historical-bulk',{role:'owner',body:{draftId:'BRD-NON-HOTEL-INCOME',rowIds:['bank-0'],direction:'credit',creditKind:'sewak_park_hotel_income'}});
  assert.equal(wrongAccount.status,400);assert.match(wrongAccount.body.error,/only in ICICI Bank 0992/i);

  const hotelIncomeBody={draftId:'BRD-HOTEL-INCOME',rowId:'bank-0',sourceKind:'external',source:'Sewak Park guest',receiptType:'hotel_income',category:'Sewak Park Hotel Income',note:'Verified hotel income'};
  const otherAdmin=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'admin',username:'other-admin',permissions:{personalAccounting:true},body:hotelIncomeBody});
  assert.equal(otherAdmin.status,403,'ordinary admins do not inherit Prashant’s verified-income authority');
  const income=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'admin',username:'prashant',permissions:{personalAccounting:true},body:hotelIncomeBody});
  assert.equal(income.status,200,JSON.stringify(income.body));
  assert.equal(income.body.receipt.createdBy,'prashant');
  assert.deepEqual([income.body.receipt.reportingUnit,income.body.receipt.reportingTreatment,income.body.receipt.hotelName,income.body.receipt.hotelLocation,income.body.receipt.incomeSource],['SEWAK_PARK_HOTEL','operating_income','Sewak Park Hotel','Sewak Park','hotel_business']);
  assert.deepEqual([income.body.rows.find(row=>row.id==='bank-0').resolution.reportingUnit,income.body.rows.find(row=>row.id==='bank-0').resolution.reportingTreatment],['SEWAK_PARK_HOTEL','operating_income']);

  const fileState=JSON.parse(fs.readFileSync(expenseFile,'utf8'));
  const vardhanDraft=debitDraft('BRD-HOTEL-VARDHAN','2098-08-05','HOTEL-VARDHAN-0992',230);
  fileState.bankReconciliationDrafts[vardhanDraft.id]=vardhanDraft;
  fs.writeFileSync(expenseFile,JSON.stringify(fileState));
  const vardhanCategory=config.ledgersByNature.SAMAST.find(item=>/repair|maintenance/i.test(item.name)).name;
  const bulk={draftId:vardhanDraft.id,rowIds:['bank-0'],direction:'debit',category:vardhanCategory,vendor:'Verified VARDHAN vendor',vendorSourceNature:'SAMAST',hotelTreatment:'vardhan_expense'};
  const bulkRoute='/api/expenses/bank-statements/personal-historical-bulk';
  assert.equal(invoke('POST',bulkRoute,{role:'admin',body:bulk}).status,403,'staff without Personal access cannot classify 0992');
  const vardhan=invoke('POST',bulkRoute,{role:'owner',body:bulk});
  assert.equal(vardhan.status,200,JSON.stringify(vardhan.body));
  const expense=vardhan.body.expenses[0],movementId=expense.id+'/PAY-001';
  assert.deepEqual([expense.nature,expense.account,expense.reportingTreatment,expense.sourceReportingUnit,expense.ledger],['SAMAST',account,'vardhan_expense','SEWAK_PARK_HOTEL',vardhanCategory]);
  assert.equal(vardhan.body.rows.find(row=>row.id==='bank-0').resolution.appId,movementId);
  assert.equal(invoke('POST',bulkRoute,{role:'owner',body:bulk}).status,409);

  const books=JSON.parse(fs.readFileSync(expenseFile,'utf8'));
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'PERSONAL',account,from:'2098-08-05',to:'2098-08-05'}});
  assert.deepEqual(ledger.body.entries.filter(row=>row.id===movementId).map(row=>[row.debit,row.entity]),[[230,'SAMAST']]);
  assert.equal(books.transfers.filter(row=>row.fromAccount===account&&row.date==='2098-08-05').length,0);
  const report=require('../modules/compact-accounting-report');
  const dates={from:'2098-08-05',to:'2098-08-05',today:'2098-08-05'};
  const hotelReport=()=>report.build({expenses:books},{...dates,entity:'PERSONAL',unit:'SEWAK_PARK_HOTEL'});
  assert.equal(hotelReport().totals.vardhanExpenses,0,'hotel outflow awaits completed bank reconciliation');
  delete books.bankReconciliationDrafts[vardhanDraft.id];
  const hotel=hotelReport();
  assert.deepEqual([hotel.totals.vardhanExpenses,hotel.totals.expenses,hotel.totals.personalUse],[230,0,0]);
  assert.equal(hotel.vardhanExpenses[0].id,movementId);
  assert.equal(report.build({expenses:books},{...dates,entity:'SAMAST'}).totals.expenses,230);
  assert.equal(report.build({expenses:books},{...dates,entity:'PERSONAL'}).totals.expenses,0);
});

test('unrelated same-date bank and ledger entries are never presented as an amount mismatch',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='ICICI Bank 0993';
  stored.expenses['EX-GENNI-STRICT']={id:'EX-GENNI-STRICT',date:'2026-09-01',nature:'PERSONAL',status:'paid',vendor:'Genni Di',particulars:'Genni Di',ledger:'FOOD EXPENSE',amount:10000,paidAmount:10000,payments:[{id:'PAY-001',date:'2026-09-01',amount:10000,account}]};
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts['BRD-IDENTITY-STRICT']={id:'BRD-IDENTITY-STRICT',account,nature:'PERSONAL',transactions:[{date:'2026-09-01',description:'UPIIntent Blinkit',reference:'797523596495',debit:186,credit:0,balance:100}],summary:{from:'2026-09-01',to:'2026-09-01',openingBalance:286,closingBalance:100,totalDebits:186,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:'BRD-IDENTITY-STRICT',account}}).body;
  assert.equal(view.summary.amount_mismatch||0,0);assert.ok(view.rows.some(x=>x.status==='missing_in_app'&&x.bank&&x.bank.debit===186));assert.ok(view.rows.some(x=>x.status==='missing_in_bank'&&x.app&&x.app.debit===10000));
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('masked account suffixes match exact bank payments and reconciliation rows sort newest first',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='ICICI Bank 0993';
  stored.expenses['EX-MASKED-200']={id:'EX-MASKED-200',date:'2026-08-30',nature:'PERSONAL',status:'paid',vendor:'xxx0465ptyes',particulars:'Transfer',amount:200,paidAmount:200,payments:[{id:'PAY-001',date:'2026-08-30',amount:200,account}]};
  stored.expenses['EX-MASKED-310']={id:'EX-MASKED-310',date:'2026-08-30',nature:'PERSONAL',status:'paid',vendor:'xxx0465ptyes',particulars:'Transfer',amount:310,paidAmount:310,payments:[{id:'PAY-001',date:'2026-08-30',amount:310,account}]};
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts['BRD-MASKED-SUFFIX']={id:'BRD-MASKED-SUFFIX',account,nature:'PERSONAL',transactions:[{date:'2026-08-29',description:'Older unrelated payment',reference:'OLD100',debit:100,credit:0,balance:510},{date:'2026-08-30',description:'UPI/9891900465/Payment fr/BANK OF BA',reference:'9891900465',debit:310,credit:0,balance:200},{date:'2026-08-30',description:'UPI/9891900465/Payment fr/BANK OF BA',reference:'9891900465',debit:200,credit:0,balance:0}],summary:{from:'2026-08-29',to:'2026-08-30',openingBalance:610,closingBalance:0,totalDebits:610,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:'BRD-MASKED-SUFFIX',account}}).body,matched=view.rows.filter(x=>x.status==='matched');
  assert.equal(matched.length,2);assert.deepEqual(matched.map(x=>x.bank.debit),[200,310],'same-day confirmed matches retain reverse statement sequence instead of unrelated ledger creation times');assert.equal(view.rows[0].bank.date,'2026-08-30');assert.equal(view.rows.at(-1).bank.date,'2026-08-29');
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('incoming reconciliation records an internal transfer in both account ledgers',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='ICICI Bank 0993';
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts['BRD-INCOMING-TRANSFER']={id:'BRD-INCOMING-TRANSFER',account,nature:'PERSONAL',transactions:[{date:'2026-08-31',description:'Sent using GAGAN LAMB',reference:'9810863742',debit:0,credit:3000,balance:3000}],summary:{from:'2026-08-31',to:'2026-08-31',openingBalance:0,closingBalance:3000,totalDebits:0,totalCredits:3000,validated:true},resolutions:{},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const made=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'owner',body:{draftId:'BRD-INCOMING-TRANSFER',rowId:'bank-0',sourceKind:'internal',fromNature:'SANKI',fromAccount:'Axis Bank 3448',classification:'owner_withdrawal',note:'Business account funded personal account'}});
  assert.equal(made.status,200,JSON.stringify(made.body));assert.equal(made.body.transfer.amount,3000);assert.equal(made.body.transfer.toAccount,account);assert.ok(made.body.rows.some(x=>x.id==='bank-0'&&x.status==='resolved'&&x.resolution.action==='create_transfer'));
  const source=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448'}}).body,destination=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'PERSONAL',account}}).body;
  assert.ok(source.entries.some(x=>x.id===made.body.transfer.id&&x.debit===3000));assert.ok(destination.entries.some(x=>x.id===made.body.transfer.id&&x.credit===3000));
  const balances=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'PERSONAL',from:'2026-08-31',to:'2026-08-31'}}).body,received=balances.accounts.find(x=>x.name===account);assert.equal(received.transferredIn,3000);assert.equal(received.reconciliationIssues.some(x=>x.reference===made.body.transfer.id),false);
  assert.notEqual(invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'owner',body:{draftId:'BRD-INCOMING-TRANSFER',rowId:'bank-0',sourceKind:'internal',fromNature:'SANKI',fromAccount:'Axis Bank 3448',classification:'owner_withdrawal',note:'duplicate'}}).status,200);
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('an unrelated admin records only an evidence-verified 0993 owner contribution without gaining PERSONAL access',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),id='BRD-ADMIN-OWNER-CONTRIBUTION',unrelatedId='BRD-ADMIN-UNRELATED-CREDIT',now=new Date().toISOString();
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,account:'Axis Bank 3448',nature:'SANKI',transactions:[{date:'2026-10-18',description:'INCOMING TRANSFER',reference:'IN12628960317832',debit:0,credit:500000,balance:500000}],summary:{from:'2026-10-18',to:'2026-10-18',openingBalance:0,closingBalance:500000,totalDebits:0,totalCredits:500000,validated:true},resolutions:{},temporaryFile:'',createdAt:now,createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};
  stored.bankReconciliationDrafts[unrelatedId]={id:unrelatedId,account:'Axis Bank 3448',nature:'SANKI',transactions:[{date:'2026-10-18',description:'CUSTOMER REFUND',reference:'PAYMENT-0993',debit:0,credit:500000,balance:500000}],summary:{from:'2026-10-18',to:'2026-10-18',openingBalance:0,closingBalance:500000,totalDebits:0,totalCredits:500000,validated:true},resolutions:{},temporaryFile:'',createdAt:now,createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const username='verified-funding-admin';
  const config=invoke('GET','/api/expenses/config',{role:'admin',username}).body;
  assert.deepEqual(config.adminOwnerContributionSource,{nature:'PERSONAL',account:'ICICI Bank 0993',toNature:'SANKI',toAccount:'Axis Bank 3448',classification:'owner_contribution',label:"Sir's personal bank account · ICICI Bank 0993",verifiedBankReferences:['IN12628960317832']});
  assert.deepEqual(config.accountsByNature.PERSONAL,[],'the dedicated action must not expose the PERSONAL account directory');
  const external=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'admin',username,body:{draftId:id,rowId:'bank-0',sourceKind:'external',source:'Gagan Sir-0993',receiptType:'owner_contribution',category:'Owner Contribution',note:'Incorrect external classification'}});assert.equal(external.status,403);
  const wrongAccount=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'admin',username,body:{draftId:id,rowId:'bank-0',sourceKind:'internal',fromNature:'PERSONAL',fromAccount:'ICICI Bank 0992',classification:'owner_contribution',note:'Wrong private source'}});assert.equal(wrongAccount.status,403);
  const wrongClass=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'admin',username,body:{draftId:id,rowId:'bank-0',sourceKind:'internal',fromNature:'PERSONAL',fromAccount:'ICICI Bank 0993',classification:'inter_entity_loan',note:'Wrong classification'}});assert.equal(wrongClass.status,403);
  const unrelated=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'admin',username,body:{draftId:unrelatedId,rowId:'bank-0',sourceKind:'internal',fromNature:'PERSONAL',fromAccount:'ICICI Bank 0993',classification:'owner_contribution',note:'Do not trust a manually selected account without bank evidence'}});assert.equal(unrelated.status,403,'plain 0993 text without Gagan or account context is not verified owner-funding evidence');
  const beforeReceipts=(stored.receipts||[]).length,made=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'admin',username,body:{draftId:id,rowId:'bank-0',sourceKind:'internal',fromNature:'PERSONAL',fromAccount:'ICICI Bank 0993',classification:'owner_contribution',note:'Owner contribution from Sir personal account · IN12628960317832'}});
  assert.equal(made.status,200,JSON.stringify(made.body));assert.deepEqual([made.body.transfer.fromNature,made.body.transfer.fromAccount,made.body.transfer.toNature,made.body.transfer.toAccount,made.body.transfer.classification,made.body.transfer.amount],['PERSONAL','ICICI Bank 0993','SANKI','Axis Bank 3448','owner_contribution',500000]);assert.equal(made.body.receipt,null);assert.ok(made.body.rows.some(x=>x.id==='bank-0'&&x.status==='resolved'));
  const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal((after.receipts||[]).length,beforeReceipts,'owner funding is a transfer, not income');
  const ownerSource=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'PERSONAL',account:'ICICI Bank 0993'}}).body,destination=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448'}}).body;
  assert.ok(ownerSource.entries.some(x=>x.id===made.body.transfer.id&&x.debit===500000));assert.ok(destination.entries.some(x=>x.id===made.body.transfer.id&&x.credit===500000));
  assert.equal(invoke('GET','/api/expenses/account-ledger',{role:'admin',username,query:{nature:'PERSONAL',account:'ICICI Bank 0993'}}).status,403);
  assert.notEqual(invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'admin',username,body:{draftId:id,rowId:'bank-0',sourceKind:'internal',fromNature:'PERSONAL',fromAccount:'ICICI Bank 0993',classification:'owner_contribution',note:'Duplicate'}}).status,200);
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/adminOwnerContributionSource/);assert.match(html,/value="owner_personal"/);assert.match(html,/ownerSource\?ownerSource\.nature/);assert.match(html,/Owner contribution from Sir personal account/);
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('PERSONAL salary-advance proofs remain private while Owner and admin can review them',t=>{
  const salaryFile=path.join(tempDir,'salary.json'),proofDir=path.join(tempDir,'expense-proofs'),salaryBaseline=fs.existsSync(salaryFile)?fs.readFileSync(salaryFile,'utf8'):null;
  const linkedNames=['personal-salary-advance-posted.jpg','personal-salary-advance-request.jpg'],unlinkedName='personal-unlinked-salary-advance.jpg',clientSuppliedName='personal-client-supplied-salary-proof.jpg',allNames=linkedNames.concat(unlinkedName,clientSuppliedName);
  t.after(()=>{if(salaryBaseline===null)fs.rmSync(salaryFile,{force:true});else fs.writeFileSync(salaryFile,salaryBaseline);allNames.forEach(name=>{fs.rmSync(path.join(proofDir,name),{force:true});fs.rmSync(path.join(proofDir,name+'.meta.json'),{force:true});});});
  fs.mkdirSync(proofDir,{recursive:true});allNames.forEach(name=>fs.writeFileSync(path.join(proofDir,name),'proof'));linkedNames.concat(unlinkedName).forEach(name=>fs.writeFileSync(path.join(proofDir,name+'.meta.json'),JSON.stringify({nature:'PERSONAL',purpose:'salary_advance',uploadedBy:'prashant',uploadedAt:new Date().toISOString()})));
  const salary=salaryBaseline?JSON.parse(salaryBaseline):{};salary.advances=salary.advances||{};salary.advanceRequests=salary.advanceRequests||{};
  salary.advances['ADV-PERSONAL-PROOF']={id:'ADV-PERSONAL-PROOF',empId:'EMP-PROOF',employeeName:'Proof Employee',amount:100,date:'2099-07-20',account:'ICICI Bank 0992',payingNature:'PERSONAL',proof:'/api/expenses/photo/'+linkedNames[0],proofs:['/api/expenses/photo/'+linkedNames[0]],active:true,createdBy:'prashant'};
  salary.advanceRequests['ADVR-PERSONAL-PROOF']={id:'ADVR-PERSONAL-PROOF',empId:'EMP-PROOF',employeeName:'Proof Employee',amount:100,date:'2099-07-21',account:'ICICI Bank 0992',payingNature:'PERSONAL',proof:'/api/expenses/photo/'+linkedNames[1],proofs:['/api/expenses/photo/'+linkedNames[1]],status:'approved',createdBy:'prashant'};
  salary.advanceRequests['ADVR-CLIENT-SUPPLIED-PROOF']={id:'ADVR-CLIENT-SUPPLIED-PROOF',empId:'EMP-PROOF',employeeName:'Proof Employee',amount:100,date:'2099-07-22',account:'ICICI Bank 0992',payingNature:'PERSONAL',proof:'/api/expenses/photo/'+clientSuppliedName,proofs:['/api/expenses/photo/'+clientSuppliedName],status:'Pending approval',createdBy:'prashant'};
  fs.writeFileSync(salaryFile,JSON.stringify(salary));
  linkedNames.forEach(name=>{
    const params={file:name};
    assert.equal(invoke('GET','/api/expenses/photo/:file',{role:'accounting',username:'accountant',params}).status,403,'accounting staff cannot open PERSONAL salary-advance proof '+name);
    assert.equal(invoke('GET','/api/expenses/photo/:file',{role:'admin',username:'prashant',params}).status,200,'admin can review the controlled PERSONAL salary-advance proof '+name);
    assert.equal(invoke('GET','/api/expenses/photo/:file',{role:'owner',params}).status,200,'Owner can review the PERSONAL salary-advance proof '+name);
  });
  assert.equal(invoke('GET','/api/expenses/photo/:file',{role:'admin',username:'prashant',params:{file:unlinkedName}}).status,403,'admin access is limited to PERSONAL proofs actually linked to a salary advance');
  assert.equal(invoke('GET','/api/expenses/photo/:file',{role:'admin',username:'prashant',params:{file:clientSuppliedName}}).status,403,'a pasted PERSONAL proof URL without salary-advance upload metadata never grants access');
  const source=fs.readFileSync(path.join(__dirname,'..','modules','expenses.js'),'utf8');assert.match(source,/personalSalaryAdvanceProofLinked\(url,req\)/);
});

test('bank interest received records the party and income category in the receiving ledger',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),account='IndusInd Bank 8181',id='BRD-BANK-INTEREST';
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,account,nature:'SANKI',transactions:[{date:'2026-09-30',description:'159355468181:Int.Pd:01-07-2026 to 30-09-2026',reference:'S84347357',debit:0,credit:10,balance:10}],summary:{from:'2026-09-30',to:'2026-09-30',openingBalance:0,closingBalance:10,totalDebits:0,totalCredits:10,validated:true},resolutions:{},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const missingCategory=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'admin',body:{draftId:id,rowId:'bank-0',sourceKind:'external',source:'IndusInd Bank',receiptType:'bank_interest',note:'Quarterly bank interest'}});assert.equal(missingCategory.status,400);assert.match(missingCategory.body.error,/income category/i);
  const made=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'admin',body:{draftId:id,rowId:'bank-0',sourceKind:'external',source:'IndusInd Bank',receiptType:'bank_interest',category:'Bank Interest Received',note:'Quarterly bank interest'}});
  assert.equal(made.status,200,JSON.stringify(made.body));assert.equal(made.body.receipt.source,'IndusInd Bank');assert.equal(made.body.receipt.receiptType,'bank_interest');assert.equal(made.body.receipt.category,'Bank Interest Received');
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account}}).body.entries.find(x=>x.id===made.body.receipt.id);assert.equal(ledger.credit,10);assert.equal(ledger.category,'Bank Interest Received');assert.match(ledger.description,/Bank interest received · IndusInd Bank · Bank Interest Received/);
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/value="bank_interest">Bank interest received/);assert.match(html,/id="biCategory"/);assert.match(html,/category:el\('biCategory'\)\.value/);
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('PERSONAL bank reconciliation records rent or security against a Rental Income floor',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),baseline=fs.readFileSync(expenseFile,'utf8'),stored=JSON.parse(baseline),account='ICICI Bank 0993',now=new Date().toISOString();
  const rentals=invoke('GET','/api/expenses/rentals',{role:'owner'});assert.equal(rentals.status,200,JSON.stringify(rentals.body));const tenancy=rentals.body.tenancies[0];assert.ok(tenancy&&tenancy.id);
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};
  stored.bankReconciliationDrafts['BRD-RENT-INCOME']={id:'BRD-RENT-INCOME',account,nature:'PERSONAL',transactions:[{date:'2026-09-20',description:'TENANT RENT RECEIVED',reference:'RENT20000',debit:0,credit:20000,balance:20000}],summary:{from:'2026-09-20',to:'2026-09-20',openingBalance:0,closingBalance:20000,totalDebits:0,totalCredits:20000,validated:true},resolutions:{},temporaryFile:'',createdAt:now,createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};
  stored.bankReconciliationDrafts['BRD-RENT-SECURITY']={id:'BRD-RENT-SECURITY',account,nature:'PERSONAL',transactions:[{date:'2026-10-21',description:'TENANT SECURITY RECEIVED',reference:'SECURITY200000',debit:0,credit:200000,balance:220000}],summary:{from:'2026-10-21',to:'2026-10-21',openingBalance:20000,closingBalance:220000,totalDebits:0,totalCredits:200000,validated:true},resolutions:{},temporaryFile:'',createdAt:now,createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const rent=invoke('POST','/api/expenses/bank-statements/create-rental',{role:'owner',body:{draftId:'BRD-RENT-INCOME',rowId:'bank-0',tenancyId:tenancy.id,kind:'rent',note:'September rent received'}});assert.equal(rent.status,200,JSON.stringify(rent.body));assert.equal(rent.body.receipt.receiptType,'rental_income');assert.equal(rent.body.receipt.category,'Rental Income');assert.equal(rent.body.receipt.tenancyId,tenancy.id);
  const security=invoke('POST','/api/expenses/bank-statements/create-rental',{role:'owner',body:{draftId:'BRD-RENT-SECURITY',rowId:'bank-0',tenancyId:tenancy.id,kind:'security',note:'Security deposit received'}});assert.equal(security.status,200,JSON.stringify(security.body));assert.equal(security.body.receipt.receiptType,'rental_security');assert.equal(security.body.receipt.category,'Rental Security Deposit');
  const saved=JSON.parse(fs.readFileSync(expenseFile,'utf8')),deposit=saved.rentals.deposits.find(x=>x.receiptId===security.body.receipt.id);assert.ok(deposit);assert.equal(deposit.amount,200000);assert.equal(deposit.tenancyId,tenancy.id);
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'PERSONAL',account}}).body.entries.find(x=>x.id===security.body.receipt.id);assert.equal(ledger.credit,200000);assert.match(ledger.description,/Rental security deposit/);
  const undone=invoke('POST','/api/expenses/bank-statements/undo',{role:'owner',body:{draftId:'BRD-RENT-SECURITY',rowId:'bank-0'}});assert.equal(undone.status,200,JSON.stringify(undone.body));const afterUndo=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(afterUndo.receipts.some(x=>x.id===security.body.receipt.id),false);assert.equal(afterUndo.rentals.deposits.some(x=>x.receiptId===security.body.receipt.id),false);
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/Record rental/);assert.match(html,/id="rentalReconTenancy"/);assert.match(html,/Security deposit received/);
  fs.writeFileSync(expenseFile,baseline);
});

test('7883 rental and security receipts honor the reviewed entity and remain linked to the rental register',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.readFileSync(file,'utf8'),account='IndusInd Bank 7883',draftId='BRD-RENT-SHARED',date='2098-07-04';
  try{
    for(const nature of ['SAMAST','PERSONAL'])for(const kind of ['rent','security']){
      const stored=JSON.parse(baseline),rental=require('../modules/rental-register'),register=rental.state(stored),tenancy=register.tenancies[0],amount=20000;
      tenancy.securityOpening=0;tenancy.securityOpeningDate='2098-07-03';
      register.invoices=[{id:'INV-RENT-SHARED',tenancyId:tenancy.id,month:'2098-07',dueDate:'2098-07-01',bankDue:10000}];register.allocations=[];register.credits=[];register.deposits=[];stored.rentals=register;
      const bankRow={date,description:'Tenant '+kind,reference:'RENT-SHARED-'+nature+'-'+kind,debit:0,credit:amount,balance:amount},bankSignature=crypto.createHash('sha256').update(JSON.stringify(bankRow)).digest('hex');
      stored.bankStatements={};stored.bankReconciliationDrafts={[draftId]:{id:draftId,nature:'SAMAST',account,transactions:[bankRow],summary:{from:date,to:date,openingBalance:0,closingBalance:amount,totalCredits:amount,totalDebits:0,validated:true},resolutions:{},transactionOwnership:{'bank-0':{nature,reason:'Reviewed tenant receipt'}},entityAssignments:{'bank-0':{nature,reason:'Reviewed tenant receipt',bankSignature}},createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'}};
      fs.writeFileSync(file,JSON.stringify(stored));
      const body={draftId,rowId:'bank-0',tenancyId:tenancy.id,kind,note:'Reviewed '+nature+' '+kind};
      const response=invoke('POST','/api/expenses/bank-statements/create-rental',{role:'admin',body});
      assert.equal(response.status,200,JSON.stringify(response.body));
      const receipt=response.body.receipt,after=JSON.parse(fs.readFileSync(file,'utf8')),resolution=after.bankReconciliationDrafts[draftId].resolutions['bank-0'];
      assert.deepEqual([receipt.nature,receipt.account,receipt.amount,receipt.tenancyId],[nature,account,amount,tenancy.id]);
      assert.equal(resolution.postingNature,nature);assert.equal(resolution.reportingNature,nature);assert.equal(receipt.reportingNature,nature);assert.equal(after.bankReconciliationDrafts[draftId].transactionOwnership['bank-0'].nature,nature);
      assert.equal(receipt.receiptType,kind==='security'?'rental_security':'rental_income');
      assert.ok(after.auditLog.some(x=>x.action==='RENTAL_RECEIPT_FROM_BANK_RECONCILIATION'&&x.subjectId===receipt.id&&x.nature===nature));
      if(kind==='security'){
        assert.equal(after.rentals.deposits.find(x=>x.receiptId===receipt.id).amount,amount);
        assert.equal(after.rentals.allocations.length,0);assert.equal(after.rentals.credits.length,0);
        assert.equal(rental.outstanding(after.rentals,after.rentals.invoices[0]),10000,'security is not rent income or a rent settlement');
      }else{
        assert.equal(after.rentals.allocations.find(x=>x.receiptId===receipt.id).amount,10000);
        assert.equal(after.rentals.credits.find(x=>x.receiptId===receipt.id).amount,10000);
        assert.equal(after.rentals.deposits.length,0);
      }
      const rentalView=invoke('GET','/api/expenses/rentals',{role:'owner'});
      assert.ok(rentalView.body.receipts.some(x=>x.id===receipt.id));assert.deepEqual(rentalView.body.integrity,[]);
      const duplicate=invoke('POST','/api/expenses/bank-statements/create-rental',{role:'admin',body});assert.equal(duplicate.status,409);
      assert.equal(JSON.parse(fs.readFileSync(file,'utf8')).receipts.filter(x=>x.id===receipt.id).length,1);
      const legacy=JSON.parse(fs.readFileSync(file,'utf8'));delete legacy.receipts.find(x=>x.id===receipt.id).reportingNature;delete legacy.bankReconciliationDrafts[draftId].resolutions['bank-0'].reportingNature;fs.writeFileSync(file,JSON.stringify(legacy));
      const repaired=invoke('POST','/api/expenses/bank-statements/retag',{role:'owner',body:{draftId,rowId:'bank-0',nature,reason:'Repair legacy rental reporting entity'}});assert.equal(repaired.status,200,JSON.stringify(repaired.body));
      const repairedStore=JSON.parse(fs.readFileSync(file,'utf8'));assert.equal(repairedStore.receipts.find(x=>x.id===receipt.id).reportingNature,nature);assert.equal(repairedStore.bankReconciliationDrafts[draftId].resolutions['bank-0'].reportingNature,nature);
      const beforeDependency=fs.readFileSync(file,'utf8'),dependent=JSON.parse(beforeDependency);
      dependent.rentals.allocations.push({id:'RA-LATER-DEPENDENCY',tenancyId:tenancy.id,invoiceId:'INV-RENT-SHARED',kind:kind==='security'?'security':'credit',creditId:kind==='rent'?dependent.rentals.credits.find(x=>x.receiptId===receipt.id).id:'',amount:10000,date,reason:'Later rental settlement'});
      fs.writeFileSync(file,JSON.stringify(dependent));const held=fs.readFileSync(file,'utf8');
      const blockedUndo=invoke('POST','/api/expenses/bank-statements/undo',{role:'admin',body:{draftId,rowId:'bank-0'}});
      assert.equal(blockedUndo.status,409,JSON.stringify(blockedUndo.body));assert.match(blockedUndo.body.error,/Reverse/);assert.equal(fs.readFileSync(file,'utf8'),held,'blocked undo cannot change receipt, deposit or allocations');
      if(kind==='security'){
        const refunded=JSON.parse(beforeDependency);refunded.rentals.deposits.push({id:'SEC-LATER-REFUND',tenancyId:tenancy.id,amount:-10000,date,reason:'Later deposit refund'});fs.writeFileSync(file,JSON.stringify(refunded));const beforeRefundUndo=fs.readFileSync(file,'utf8');
        assert.equal(invoke('POST','/api/expenses/bank-statements/undo',{role:'admin',body:{draftId,rowId:'bank-0'}}).status,409);
        assert.equal(fs.readFileSync(file,'utf8'),beforeRefundUndo);
      }
      fs.writeFileSync(file,beforeDependency);
      const undone=invoke('POST','/api/expenses/bank-statements/undo',{role:'admin',body:{draftId,rowId:'bank-0'}});
      assert.equal(undone.status,200,JSON.stringify(undone.body));const clean=JSON.parse(fs.readFileSync(file,'utf8'));
      assert.equal(clean.receipts.some(x=>x.id===receipt.id),false);
      for(const key of ['allocations','credits','deposits'])assert.equal(clean.rentals[key].some(x=>x.receiptId===receipt.id),false);
    }
  }finally{fs.writeFileSync(file,baseline);}
});

test('7883 rental receipts require an explicit entity, reject bank reversals and respect rental permissions',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.readFileSync(file,'utf8'),account='IndusInd Bank 7883',draftId='BRD-RENT-GUARDS',date='2098-07-05';
  try{
    const stored=JSON.parse(baseline),tenancy=require('../modules/rental-register').state(stored).tenancies[0];
    stored.bankStatements={};stored.bankReconciliationDrafts={[draftId]:{id:draftId,nature:'SAMAST',account,transactions:[{date,description:'Tenant security',reference:'SECURITY-GUARDS',debit:0,credit:1234,balance:1234}],summary:{from:date,to:date,openingBalance:0,closingBalance:1234,totalCredits:1234,totalDebits:0,validated:true},resolutions:{},createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'}};
    fs.writeFileSync(file,JSON.stringify(stored));
    const body={draftId,rowId:'bank-0',tenancyId:tenancy.id,kind:'security',note:'Reviewed deposit'};
    const unknown=invoke('POST','/api/expenses/bank-statements/create-rental',{role:'owner',body});assert.equal(unknown.status,409);assert.match(unknown.body.error,/Tag this 7883/);
    assert.equal(invoke('POST','/api/expenses/bank-statements/create-rental',{role:'admin',username:'finance-admin',permissions:{personalAccounting:true},body}).status,403);
    for(const [role,username,expected] of [['owner','owner-user',true],['admin','prashant',true],['admin','finance-admin',false],['claimant','arshpreet',false]])assert.equal(invoke('GET','/api/expenses/config',{role,username}).body.canManageRentals,expected);
    const covered=JSON.parse(fs.readFileSync(file,'utf8'));covered.bankReconciliationDrafts[draftId].transactionOwnership={'bank-0':{nature:'SAMAST',reason:'Reviewed'}};
    const coveredRegister=require('../modules/rental-register').state(covered),coveredTenancy=coveredRegister.tenancies.find(x=>x.id===tenancy.id);coveredTenancy.securityOpening=1234;coveredTenancy.securityOpeningDate=date;covered.rentals=coveredRegister;fs.writeFileSync(file,JSON.stringify(covered));
    const beforeCovered=fs.readFileSync(file,'utf8'),opening=invoke('POST','/api/expenses/bank-statements/create-rental',{role:'owner',body});assert.equal(opening.status,409);assert.match(opening.body.error,/opening security balance/);assert.equal(fs.readFileSync(file,'utf8'),beforeCovered);
    const reversed=JSON.parse(fs.readFileSync(file,'utf8'));reversed.bankReconciliationDrafts[draftId].transactionOwnership={'bank-0':{nature:'SAMAST',reason:'Reviewed'}};reversed.bankReconciliationDrafts[draftId].transactions[0].reversal=true;reversed.bankReconciliationDrafts[draftId].transactions[0].description='REVERSED : Failed UPI';fs.writeFileSync(file,JSON.stringify(reversed));
    const reversal=invoke('POST','/api/expenses/bank-statements/create-rental',{role:'owner',body});assert.equal(reversal.status,409);assert.match(reversal.body.error,/bank reversal/);
    assert.equal(JSON.parse(fs.readFileSync(file,'utf8')).receipts.length,(stored.receipts||[]).length);
  }finally{fs.writeFileSync(file,baseline);}
});

test('salary advance funding links one internal transfer without double-counting the source debit',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),salaryFile=path.join(tempDir,'salary.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),expenseBaseline=JSON.parse(JSON.stringify(stored)),salaryBaseline=fs.existsSync(salaryFile)?fs.readFileSync(salaryFile,'utf8'):null,now=new Date().toISOString(),destination='Prashant Axis 3645';
  const salary={employees:{EMP1:{id:'EMP1',name:'Prashant'}},advances:{'ADV-00030':{id:'ADV-00030',empId:'EMP1',employeeName:'Prashant',amount:10000,date:'2026-08-31',account:'Axis Bank 3448',reference:'SALARY ADVANCE',recoveries:[],active:true,createdAt:now}},advanceAudit:[]};fs.writeFileSync(salaryFile,JSON.stringify(salary));
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts['BRD-SALARY-ADVANCE-FUNDING']={id:'BRD-SALARY-ADVANCE-FUNDING',account:destination,nature:'SANKI',transactions:[{date:'2026-09-02',description:'INB IFT BHARAT SAMAST GARMENTS',reference:'ADVANCE10000',debit:0,credit:10000,balance:10000}],summary:{from:'2026-09-02',to:'2026-09-02',openingBalance:0,closingBalance:10000,totalDebits:0,totalCredits:10000,validated:true},resolutions:{},temporaryFile:'',createdAt:now,createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const candidates=invoke('GET','/api/expenses/salary-advance-transfer-candidates',{role:'owner',query:{amount:'10000',sourceAccount:'Axis Bank 3448'}});assert.equal(candidates.status,200);assert.deepEqual(candidates.body.advances.map(x=>x.id),['ADV-00030']);
  const made=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'owner',body:{draftId:'BRD-SALARY-ADVANCE-FUNDING',rowId:'bank-0',sourceKind:'internal',fromNature:'SANKI',fromAccount:'Axis Bank 3448',classification:'salary_advance_funding',salaryAdvanceId:'ADV-00030',note:'Salary advance deposited into employee operating account'}});
  assert.equal(made.status,200,JSON.stringify(made.body));assert.equal(made.body.transfer.salaryAdvanceId,'ADV-00030');assert.equal(made.body.transfer.toAccount,destination);assert.equal(made.body.transfer.date,'2026-09-02');
  const savedSalary=JSON.parse(fs.readFileSync(salaryFile,'utf8')),advance=savedSalary.advances['ADV-00030'];assert.equal(advance.fundingTransferId,made.body.transfer.id);assert.equal(advance.active,true);assert.deepEqual(advance.recoveries,[]);assert.ok(savedSalary.advanceAudit.some(x=>x.action==='FUNDING_TRANSFER_LINKED'&&x.advanceId==='ADV-00030'));
  const source=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448'}}).body,dest=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:destination}}).body;
  assert.equal(source.entries.filter(x=>x.id===made.body.transfer.id&&x.debit===10000).length,1);assert.equal(source.entries.some(x=>x.id==='ADV-00030'),false,'linked advance must not create a second bank debit');assert.equal(dest.entries.filter(x=>x.id===made.body.transfer.id&&x.credit===0&&x.actualCredit===10000&&x.kind==='salary_advance_funding').length,1,'destination shows bank evidence without treating the advance as usable company funds');
  const duplicate=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'owner',body:{draftId:'BRD-SALARY-ADVANCE-FUNDING',rowId:'bank-0',sourceKind:'internal',fromNature:'SANKI',fromAccount:'Axis Bank 3448',classification:'salary_advance_funding',salaryAdvanceId:'ADV-00030',note:'duplicate'}});assert.notEqual(duplicate.status,200);
  assert.equal(invoke('POST','/api/expenses/transfers/:id/delete',{role:'owner',params:{id:made.body.transfer.id},body:{reason:'Test reversal'}}).status,200);const unlinked=JSON.parse(fs.readFileSync(salaryFile,'utf8')).advances['ADV-00030'];assert.equal(unlinked.fundingTransferId,undefined,'deleting the transfer must make the advance linkable again');
  fs.writeFileSync(expenseFile,JSON.stringify(expenseBaseline));if(salaryBaseline===null)fs.unlinkSync(salaryFile);else fs.writeFileSync(salaryFile,salaryBaseline);
});

test('incoming salary-advance selector renders returned candidates without getting stuck',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  const loader=html.match(/function loadSalaryAdvanceCandidates\(\)[\s\S]*?\n\s*function syncBankIncomingClassification/)[0];
  assert.match(loader,/fmt\(a\.amount\)/);
  assert.doesNotMatch(loader,/money\(a\.amount\)/);
  assert.match(loader,/if\(!d\.success\)/);
});

test('discarding a temporary bank preview removes only that draft and its temporary file',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored)),temporaryFile=path.join(tempDir,'bank-statement-drafts','discard-preview.csv');
  fs.writeFileSync(temporaryFile,'temporary statement');stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts['BRD-DISCARD']={id:'BRD-DISCARD',account:'Axis Bank 3448',nature:'SANKI',transactions:[],summary:{from:'2026-08-25',to:'2026-08-27'},resolutions:{'bank-0':{action:'exclude'}},temporaryFile,createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};stored.bankStatements=stored.bankStatements||{};stored.bankStatements['Axis Bank 3448']=stored.bankStatements['Axis Bank 3448']||{transactions:{official:{id:'official'}},imports:[]};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  assert.equal(invoke('POST','/api/expenses/bank-statements/discard-draft',{role:'admin',body:{draftId:'BRD-DISCARD'}}).status,400);
  const discarded=invoke('POST','/api/expenses/bank-statements/discard-draft',{role:'admin',body:{draftId:'BRD-DISCARD',reason:'Restart with new reconciliation workflow'}});assert.equal(discarded.status,200,JSON.stringify(discarded.body));assert.equal(discarded.body.discarded.from,'2026-08-25');assert.equal(fs.existsSync(temporaryFile),false);
  const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(after.bankReconciliationDrafts['BRD-DISCARD'],undefined);assert.ok(after.bankStatements['Axis Bank 3448'].transactions.official);fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('IndusInd 7883 uses one physical reconciliation book and derives each matched row entity from its source',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(expenseFile)?fs.readFileSync(expenseFile,'utf8'):null,stored=baseline?JSON.parse(baseline):{},account='IndusInd Bank 7883',draftId='BRD-SHARED-7883-ENTITY-TAGS',date='2098-08-21';
  try{
    stored.bankStatements=stored.bankStatements||{};
    stored.bankStatements[account]={transactions:{business:{id:'BTX-BUSINESS',date:'2026-08-20',debit:10,credit:0,balance:90}},imports:[{id:'BST-SAMAST-LEGACY',reconciliationRows:[{rowId:'bank-0',bank:{id:'BTX-BUSINESS-HISTORY',date:'2026-08-19',debit:5,credit:0,balance:95}}]}],reconciledThrough:'2026-08-20'};
    stored.bankStatements['PERSONAL|'+account]={transactions:{personal:{id:'BTX-PERSONAL',date:'2026-08-21',debit:20,credit:0,balance:80}},imports:[{id:'BST-PERSONAL-LEGACY',reconciliationRows:[{rowId:'bank-0',bank:{id:'BTX-PERSONAL-HISTORY',date:'2026-08-18',debit:7,credit:0,balance:93}}]}],reconciledThrough:'2026-08-21'};
    delete (stored.sharedBankReconciliationConflicts||{})[account];
    const priorMigrationAudits=(stored.auditLog||[]).filter(x=>x.action==='SHARED_BANK_RECONCILIATION_BOOK_MERGED'&&x.subjectId===account).length;
    stored.expenses=stored.expenses||{};
    stored.expenses['EX-TAG-SAMAST']={id:'EX-TAG-SAMAST',date,nature:'SAMAST',status:'paid',approvedAt:date+'T09:00:00.000Z',vendor:'SAMAST guard',particulars:'SAMAST salary',ledger:'Salary',amount:100,paidAmount:100,payments:[{id:'PAY-001',date,amount:100,account,bankReference:'SAMAST-7883-REF'}]};
    stored.expenses['EX-TAG-PERSONAL']={id:'EX-TAG-PERSONAL',date,nature:'PERSONAL',status:'paid',approvedAt:date+'T09:05:00.000Z',vendor:'Personal vendor',particulars:'Personal payment',ledger:'Personal Expense',amount:200,paidAmount:200,payments:[{id:'PAY-001',date,amount:200,account,bankReference:'PERSONAL-7883-REF'}]};
    stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};
    stored.bankReconciliationDrafts[draftId]={id:draftId,account,nature:'SAMAST',transactions:[
      {date,description:'SAMAST guard payment',reference:'SAMAST-7883-REF',debit:100,credit:0,balance:900},
      {date,description:'Personal vendor payment',reference:'PERSONAL-7883-REF',debit:200,credit:0,balance:700}
    ],summary:{from:date,to:date,openingBalance:1000,closingBalance:700,totalDebits:300,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',originalName:'shared-7883.csv',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};
    fs.writeFileSync(expenseFile,JSON.stringify(stored));

    const personal=invoke('GET','/api/expenses/bank-statements',{role:'owner',query:{nature:'PERSONAL',account}});
    assert.equal(personal.status,403,'7883 must not expose a second PERSONAL reconciliation book');
    const shared=invoke('GET','/api/expenses/bank-statements',{role:'owner',query:{nature:'SAMAST',account,draftId}});
    assert.equal(shared.status,200,JSON.stringify(shared.body));
    assert.deepEqual(new Set(shared.body.transactions.map(x=>x.id)),new Set(['BTX-BUSINESS','BTX-PERSONAL']),'legacy histories migrate into one physical book');
    const migrated=JSON.parse(fs.readFileSync(expenseFile,'utf8'));
    assert.equal(migrated.bankStatements['PERSONAL|'+account],undefined);
    assert.ok(migrated.bankStatements[account]);
    assert.deepEqual([migrated.bankStatements[account].transactions.business.entityTag.nature,migrated.bankStatements[account].transactions.business.transactionNature],['SAMAST','SAMAST']);
    assert.deepEqual([migrated.bankStatements[account].transactions.personal.entityTag.nature,migrated.bankStatements[account].transactions.personal.transactionNature],['PERSONAL','PERSONAL']);
    const migratedImports=Object.fromEntries(migrated.bankStatements[account].imports.map(record=>[record.id,record]));
    assert.deepEqual([migratedImports['BST-SAMAST-LEGACY'].reconciliationRows[0].entityTag.nature,migratedImports['BST-SAMAST-LEGACY'].reconciliationRows[0].bank.entityTag.nature],['SAMAST','SAMAST']);
    assert.deepEqual([migratedImports['BST-PERSONAL-LEGACY'].reconciliationRows[0].entityTag.nature,migratedImports['BST-PERSONAL-LEGACY'].reconciliationRows[0].bank.entityTag.nature],['PERSONAL','PERSONAL']);
    const migratedBookSnapshot=JSON.stringify(migrated.bankStatements[account]),migrationSnapshot=JSON.stringify(migrated.oneTimeMigrations['merge-indusind-7883-physical-bank-book-v1']),migrationAuditCount=(migrated.auditLog||[]).filter(x=>x.action==='SHARED_BANK_RECONCILIATION_BOOK_MERGED'&&x.subjectId===account).length;
    assert.equal(migrationAuditCount,priorMigrationAudits+1);
    const secondRead=invoke('GET','/api/expenses/bank-statements',{role:'owner',query:{nature:'SAMAST',account,draftId}});assert.equal(secondRead.status,200,JSON.stringify(secondRead.body));
    const afterSecondRead=JSON.parse(fs.readFileSync(expenseFile,'utf8'));
    assert.equal(JSON.stringify(afterSecondRead.bankStatements[account]),migratedBookSnapshot,'running the migration again must not rewrite stamped history');
    assert.equal(JSON.stringify(afterSecondRead.oneTimeMigrations['merge-indusind-7883-physical-bank-book-v1']),migrationSnapshot,'migration provenance is stable after the first pass');
    assert.equal((afterSecondRead.auditLog||[]).filter(x=>x.action==='SHARED_BANK_RECONCILIATION_BOOK_MERGED'&&x.subjectId===account).length,migrationAuditCount,'idempotent reads must not add another migration audit');

    const ownerConfig=invoke('GET','/api/expenses/config',{role:'owner'}).body;
    assert.equal(ownerConfig.reconciliationAccountsByNature.PERSONAL.includes(account),false,'the shared physical account is reconciled once under SAMAST');
    assert.ok(ownerConfig.reconciliationAccountsByNature.SAMAST.includes(account));
    assert.equal(ownerConfig.reconciliationNatureByAccount[account],'SAMAST','the PERSONAL ledger entry point opens the canonical shared reconciliation workspace');
    assert.ok(ownerConfig.ledgerAccountsByNature.PERSONAL.includes(account),'PERSONAL reporting still exposes its side of 7883');
    assert.ok(ownerConfig.payingAccountsByNature.PERSONAL.includes(account),'PERSONAL payments may still be recorded through 7883');

    const view=shared.body.draft,byAppId=id=>view.rows.find(row=>row.app&&row.app.id===id),samast=byAppId('EX-TAG-SAMAST/PAY-001'),personalRow=byAppId('EX-TAG-PERSONAL/PAY-001');
    assert.ok(samast,JSON.stringify(view.rows));assert.ok(personalRow,JSON.stringify(view.rows));
    assert.deepEqual([samast.entityTag.nature,samast.entityTag.status,samast.entityTag.source,samast.transactionNature],['SAMAST','derived','linked_ledger','SAMAST']);
    assert.deepEqual([personalRow.entityTag.nature,personalRow.entityTag.status,personalRow.entityTag.source,personalRow.transactionNature],['PERSONAL','derived','linked_ledger','PERSONAL']);
    assert.deepEqual(samast.entityTag.linkedRecordIds,['EX-TAG-SAMAST/PAY-001']);
    assert.deepEqual(personalRow.entityTag.linkedRecordIds,['EX-TAG-PERSONAL/PAY-001']);
  }finally{if(baseline===null)fs.rmSync(expenseFile,{force:true});else fs.writeFileSync(expenseFile,baseline);}
});

test('7883 entity retagging is restricted, audited and safely corrects only supported linked sources',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(expenseFile)?fs.readFileSync(expenseFile,'utf8'):null,stored=baseline?JSON.parse(baseline):{},account='IndusInd Bank 7883',draftId='BRD-SHARED-7883-RETAG',date='2098-08-22',expenseId='EX-TAG-RETAG',adjustmentId='ADJ-TAG-RETAG',transferId='TR-TAG-REIMBURSEMENT';
  try{
    stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={transactions:{},imports:[]};delete stored.bankStatements['PERSONAL|'+account];
    stored.expenses=stored.expenses||{};stored.expenses[expenseId]={id:expenseId,date,nature:'SAMAST',status:'paid',approvedAt:date+'T09:00:00.000Z',vendor:'SAMAST cleaner',particulars:'Building cleaning',ledger:'Cleaning',amount:300,paidAmount:300,payments:[{id:'PAY-001',date,amount:300,account,bankReference:'RETAG-7883-REF'}]};
    stored.expenses['EX-TAG-REIMBURSEMENT']={id:'EX-TAG-REIMBURSEMENT',date,nature:'SANKI',status:'paid',approvedAt:date+'T08:00:00.000Z',vendor:'Reimbursed vendor',particulars:'Company reimbursement',ledger:'Miscellaneous Expenses',amount:71118,paidAmount:71118,reimbursementAmount:71118,reimbursementStatus:'reimbursed',payments:[],reimbursementPayments:[{id:'REIM-001',date,amount:71118,account,accountNatures:['PERSONAL'],settledByTransferId:transferId}]};
    stored.transfers=stored.transfers||[];stored.transfers.push({id:transferId,date,nature:'PERSONAL',fromNature:'PERSONAL',toNature:'PERSONAL',fromAccount:account,toAccount:'HDFC 7376',amount:71118,classification:'internal_transfer',reimbursementAllocations:[{expenseId:'EX-TAG-REIMBURSEMENT',paymentId:'REIM-001',amount:71118}]});
    stored.adjustments=stored.adjustments||[];stored.adjustments.push({id:adjustmentId,date,nature:'SAMAST',account,amount:-40,note:'Simple bank charge adjustment',bankReference:'ADJUSTMENT-7883-REF'});
    stored.reconciliationExpenses=stored.reconciliationExpenses||[];stored.reconciliationExpenses.push({id:'BRE-'+adjustmentId,date,nature:'SAMAST',account,amount:40,adjustmentId,category:'Bank Charges'});
    const adjustmentBankRow={date,description:'Simple bank charge adjustment',reference:'ADJUSTMENT-7883-REF',debit:40,credit:0,balance:610};
    stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[draftId]={id:draftId,account,nature:'SAMAST',transactions:[
      {date,description:'SAMAST cleaner',reference:'RETAG-7883-REF',debit:300,credit:0,balance:700},
      {date,description:'Unidentified withdrawal',reference:'UNIDENTIFIED-7883-REF',debit:50,credit:0,balance:650},
      adjustmentBankRow
    ],summary:{from:date,to:date,openingBalance:1000,closingBalance:610,totalDebits:390,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const unknownRowId='bank-1',unknownBody={draftId,rowId:unknownRowId,nature:'PERSONAL',reason:'Owner confirmed this unidentified bank transaction was personal'};
    assert.equal(invoke('POST','/api/expenses/bank-statements/retag',{role:'claimant',body:unknownBody}).status,403);
    assert.equal(invoke('POST','/api/expenses/bank-statements/retag',{role:'accounting',username:'personal-bookkeeper',permissions:{personalAccounting:true},body:unknownBody}).status,403,'PERSONAL-book access alone must not grant this audited mutation');
    assert.equal(invoke('POST','/api/expenses/bank-statements/retag',{role:'owner',body:{draftId,rowId:unknownRowId,nature:'SERVICES',reason:'Invalid entity'}}).status,400);
    assert.equal(invoke('POST','/api/expenses/bank-statements/retag',{role:'owner',body:{draftId,rowId:unknownRowId,nature:'PERSONAL',reason:''}}).status,400);
    const linkedConflict=invoke('POST','/api/expenses/bank-statements/retag',{role:'owner',body:{draftId,rowId:'bank-0',nature:'PERSONAL',reason:'Attempt to contradict a reliable linked source'}});
    assert.equal(linkedConflict.status,409);assert.match(linkedConflict.body.error,/category/i);assert.deepEqual([linkedConflict.body.sourceNature,linkedConflict.body.requestedNature],['SAMAST','PERSONAL']);
    let after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(after.expenses[expenseId].nature,'SAMAST','an incompatible expense category blocks source correction');

    const correctionReason='Reviewed adjustment belongs to the PERSONAL side of the shared bank account',changed=invoke('POST','/api/expenses/bank-statements/retag',{role:'admin',username:'finance-admin',permissions:{personalAccounting:true},body:{draftId,rowId:'bank-2',nature:'PERSONAL',reason:correctionReason}});
    assert.equal(changed.status,200,JSON.stringify(changed.body));
    const row=changed.body.rows.find(x=>x.id==='bank-2');assert.ok(row);
    assert.deepEqual([row.entityTag.nature,row.entityTag.status,row.entityTag.source,row.entityTag.sourceNature,row.entityTag.sourceConflict],['PERSONAL','manual','manual','PERSONAL',false]);
    after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));
    const correctedAdjustment=after.adjustments.find(x=>x.id===adjustmentId),correctedReconciliationExpense=after.reconciliationExpenses.find(x=>x.adjustmentId===adjustmentId);
    assert.deepEqual([correctedAdjustment.nature,correctedAdjustment.amount,correctedAdjustment.account],['PERSONAL',-40,account]);
    assert.equal(correctedReconciliationExpense.nature,'PERSONAL');
    assert.deepEqual(after.bankReconciliationDrafts[draftId].transactions[2],adjustmentBankRow,'retagging preserves the original bank statement evidence');
    assert.equal(after.expenses[expenseId].nature,'SAMAST');
    assert.ok(after.bankReconciliationDrafts[draftId].decisionAudit.some(x=>x.action==='retag_transaction_ownership'&&x.rowId==='bank-2'));
    assert.ok(after.auditLog.some(x=>x.action==='BANK_RECONCILIATION_SOURCE_ENTITY_CORRECTED'&&x.subjectId===adjustmentId&&x.note===correctionReason));
    assert.ok(after.auditLog.some(x=>x.action==='BANK_RECONCILIATION_TRANSACTION_RETAGGED'&&x.subjectId===draftId&&x.note===correctionReason));

    const taggedUnknown=invoke('POST','/api/expenses/bank-statements/retag',{role:'owner',body:unknownBody});
    assert.equal(taggedUnknown.status,200,JSON.stringify(taggedUnknown.body));
    const taggedUnknownRow=taggedUnknown.body.rows.find(x=>x.id===unknownRowId);assert.deepEqual([taggedUnknownRow.entityTag.nature,taggedUnknownRow.entityTag.status,taggedUnknownRow.entityTag.sourceConflict],['PERSONAL','manual',false]);
    after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));after.bankReconciliationDrafts[draftId].resolutions[unknownRowId]={action:'create_adjustment',reason:'Temporarily classified bank withdrawal',category:'Bank Charges',postingNature:'PERSONAL'};fs.writeFileSync(expenseFile,JSON.stringify(after));
    const cleared=invoke('POST','/api/expenses/bank-statements/retag',{role:'admin',username:'finance-admin',permissions:{personalAccounting:true},body:{draftId,rowId:unknownRowId,nature:'UNKNOWN',reason:'Evidence is insufficient; return this transaction to review'}});
    assert.equal(cleared.status,200,JSON.stringify(cleared.body));
    const clearedRow=cleared.body.rows.find(x=>x.id===unknownRowId);assert.ok(clearedRow);assert.deepEqual([clearedRow.entityTag.nature,clearedRow.ownershipUnresolved,cleared.body.canFinalizeTransactions],['',true,false]);
    after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(after.bankReconciliationDrafts[draftId].transactionOwnership[unknownRowId],undefined);assert.equal(after.bankReconciliationDrafts[draftId].resolutions[unknownRowId].postingNature,undefined,'clearing the tag must also clear stale posting ownership');

    const refreshed=invoke('GET','/api/expenses/bank-statements',{role:'owner',query:{nature:'SAMAST',account,draftId}});assert.equal(refreshed.status,200,JSON.stringify(refreshed.body));
    const transferRow=refreshed.body.draft.rows.find(value=>value.app&&value.app.id===transferId&&!value.bank);assert.ok(transferRow,JSON.stringify(refreshed.body.draft.rows));
    const transferChanged=invoke('POST','/api/expenses/bank-statements/retag',{role:'owner',body:{draftId,rowId:transferRow.id,nature:'SANKI',reason:'Confirmed company transfer source'}});assert.equal(transferChanged.status,200,JSON.stringify(transferChanged.body));
    after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));const correctedTransfer=after.transfers.find(value=>value.id===transferId),linkedPayment=after.expenses['EX-TAG-REIMBURSEMENT'].reimbursementPayments[0];
    assert.deepEqual([correctedTransfer.nature,correctedTransfer.fromNature,correctedTransfer.toNature],['SANKI','SANKI','SANKI']);assert.deepEqual(linkedPayment.accountNatures,['SANKI']);assert.equal(linkedPayment.settledByTransferId,transferId);
  }finally{if(baseline===null)fs.rmSync(expenseFile,{force:true});else fs.writeFileSync(expenseFile,baseline);}
});

test('Prashant can retag a 7883 credit-card payment graph to SANKI without changing money or allocation beneficiaries',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),cardFile=path.join(tempDir,'credit-cards.json'),expenseBaseline=fs.existsSync(expenseFile)?fs.readFileSync(expenseFile):null,cardBaseline=fs.existsSync(cardFile)?fs.readFileSync(cardFile):null;
  const account='IndusInd Bank 7883',cardId='CC-RETAG-7376',paymentId='CCP-RETAG-7376',transferId='TR-RETAG-7376',draftId='BRD-RETAG-CARD-7883',date='2098-10-16';
  try{
    const stored=expenseBaseline?JSON.parse(expenseBaseline):{};stored.expenses={};stored.receipts=[];stored.adjustments=[];stored.vendorAdvances=[];stored.reconciliationExpenses=[];stored.bankStatements={};stored.bankDateOverrides={};stored.bankReconciliationLinks={};stored.bankReconciliationApprovals={};stored.bankMovementAuthority={};stored.openingBalancesByNature={SAMAST:{[account]:0}};
    stored.transfers=[{id:transferId,date,nature:'PERSONAL',fromNature:'PERSONAL',toNature:'PERSONAL',fromAccount:account,toAccount:'HDFC 7376',amount:71118,classification:'internal_transfer',creditCardPaymentId:paymentId,reference:'CARD-ENTITY-RETAG',proof:'/proof.jpg'}];
    stored.creditCardSettlementAllocations=[{id:'CCA-RETAG-PERSONAL',cardId,cardName:'HDFC 7376',creditCardPaymentId:paymentId,date,amount:40000,payerNature:'PERSONAL',beneficiaryNature:'PERSONAL',payingAccount:account,status:'self'},{id:'CCA-RETAG-SANKI',cardId,cardName:'HDFC 7376',creditCardPaymentId:paymentId,date,amount:31118,payerNature:'PERSONAL',beneficiaryNature:'SANKI',payingAccount:account,status:'due'}];
    stored.bankReconciliationDrafts={[draftId]:{id:draftId,account,nature:'SAMAST',transactions:[],summary:{from:date,to:date,openingBalance:0,closingBalance:0,totalDebits:0,totalCredits:0,validated:true},resolutions:{},createdBy:'prashant',createdAt:new Date().toISOString(),expiresAt:'2099-01-01T00:00:00.000Z'}};
    const cards={cards:{[cardId]:{id:cardId,name:'HDFC',last4:'7376',active:true}},payments:[{id:paymentId,cardId,nature:'PERSONAL',account,date,amount:71118,reference:'CARD-ENTITY-RETAG',proof:'/proof.jpg',allocations:[{nature:'PERSONAL',amount:40000},{nature:'SANKI',amount:31118}]}],statements:{},audit:[],auditSeq:0};
    fs.writeFileSync(expenseFile,JSON.stringify(stored));fs.writeFileSync(cardFile,JSON.stringify(cards));
    const view=invoke('GET','/api/expenses/bank-statements',{role:'admin',permissions:{personalAccounting:true},query:{nature:'SAMAST',account,draftId}}).body.draft,row=view.rows.find(value=>value.app&&value.app.id===transferId&&!value.bank);assert.ok(row,JSON.stringify(view.rows));
    const changed=invoke('POST','/api/expenses/bank-statements/retag',{role:'admin',permissions:{personalAccounting:true},body:{draftId,rowId:row.id,nature:'SANKI',reason:'Confirmed HDFC 7376 company card payment'}});assert.equal(changed.status,200,JSON.stringify(changed.body));
    const after=JSON.parse(fs.readFileSync(expenseFile)),afterCards=JSON.parse(fs.readFileSync(cardFile)),transfer=after.transfers[0],payment=afterCards.payments[0];
    assert.deepEqual([transfer.nature,transfer.fromNature,transfer.toNature,transfer.amount,transfer.fromAccount,transfer.toAccount],['SANKI','SANKI','SANKI',71118,account,'HDFC 7376']);
    assert.deepEqual([payment.nature,payment.amount,payment.account],['SANKI',71118,account]);assert.deepEqual(payment.allocations,[{nature:'PERSONAL',amount:40000},{nature:'SANKI',amount:31118}]);
    assert.deepEqual(after.creditCardSettlementAllocations.map(value=>[value.beneficiaryNature,value.payerNature,value.status]),[['PERSONAL','SANKI','due'],['SANKI','SANKI','self']]);
    assert.ok(after.auditLog.some(value=>value.action==='BANK_RECONCILIATION_SOURCE_ENTITY_CORRECTED'&&value.subjectId===transferId));assert.ok(afterCards.audit.some(value=>value.action==='CARD_PAYMENT_ENTITY_CORRECTED_FROM_BANK_RECONCILIATION'&&value.subjectId===paymentId));
  }finally{if(expenseBaseline)fs.writeFileSync(expenseFile,expenseBaseline);else fs.rmSync(expenseFile,{force:true});if(cardBaseline)fs.writeFileSync(cardFile,cardBaseline);else fs.rmSync(cardFile,{force:true});}
});

test('7883 amount and date suggestions never auto-assign a shared-account entity',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(expenseFile)?fs.readFileSync(expenseFile,'utf8'):null,stored=baseline?JSON.parse(baseline):{},account='IndusInd Bank 7883',draftId='BRD-SHARED-7883-AMOUNT-ONLY',date='2098-08-23',expenseId='EX-TAG-AMOUNT-ONLY';
  try{
    stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={transactions:{},imports:[]};delete stored.bankStatements['PERSONAL|'+account];
    stored.expenses=stored.expenses||{};stored.expenses[expenseId]={id:expenseId,date,nature:'SAMAST',status:'paid',approvedAt:date+'T09:00:00.000Z',vendor:'Unique SAMAST ledger party',particulars:'Unreferenced building work',ledger:'Civil Work',amount:9876.54,paidAmount:9876.54,payments:[{id:'PAY-001',date,amount:9876.54,account}]};
    stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[draftId]={id:draftId,account,nature:'SAMAST',transactions:[{date,description:'Unidentified unrelated counterparty',reference:'998877665544',debit:9876.54,credit:0,balance:123.46}],summary:{from:date,to:date,openingBalance:10000,closingBalance:123.46,totalDebits:9876.54,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const response=invoke('GET','/api/expenses/bank-statements',{role:'owner',query:{nature:'SAMAST',account,draftId}});assert.equal(response.status,200,JSON.stringify(response.body));
    const view=response.body.draft,row=view.rows.find(x=>x.id==='bank-0');assert.ok(row&&row.app,JSON.stringify(view.rows));assert.equal(row.app.id,expenseId+'/PAY-001');assert.equal(row.referenceVerified,false,'amount/date-only evidence is not a verified identity');
    assert.deepEqual([row.entityTag.nature,row.transactionNature,row.ownershipUnresolved],['','',true],'an unconfirmed suggestion must not decide SAMAST versus PERSONAL');
    assert.equal(view.canFinalizeTransactions,false);
  }finally{if(baseline===null)fs.rmSync(expenseFile,{force:true});else fs.writeFileSync(expenseFile,baseline);}
});

test('7883 source conflicts remain unresolved and cannot be finalized',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(expenseFile)?fs.readFileSync(expenseFile,'utf8'):null,stored=baseline?JSON.parse(baseline):{},account='IndusInd Bank 7883',draftId='BRD-SHARED-7883-SOURCE-CONFLICT',date='2098-08-24',expenseId='EX-TAG-SOURCE-CONFLICT',appId=expenseId+'/PAY-001';
  try{
    stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={transactions:{},imports:[]};delete stored.bankStatements['PERSONAL|'+account];
    stored.expenses=stored.expenses||{};stored.expenses[expenseId]={id:expenseId,date,nature:'SAMAST',status:'paid',approvedAt:date+'T09:00:00.000Z',vendor:'SAMAST guard',particulars:'Building guard payment',ledger:'Salary',amount:500,paidAmount:500,payments:[{id:'PAY-001',date,amount:500,account,bankReference:'CONFLICT-7883-REF'}]};
    stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[draftId]={id:draftId,account,nature:'SAMAST',transactions:[{date,description:'SAMAST guard payment',reference:'CONFLICT-7883-REF',debit:500,credit:0,balance:500}],summary:{from:date,to:date,openingBalance:1000,closingBalance:500,totalDebits:500,totalCredits:0,validated:true},resolutions:{'bank-0':{action:'link_existing',appId,reason:'Existing confirmed ledger link',postingNature:'PERSONAL'}},transactionOwnership:{'bank-0':{nature:'PERSONAL',reason:'Legacy conflicting manual tag',by:'owner-user',at:'2098-08-24T10:00:00.000Z',source:'manual'}},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId,account}});assert.equal(view.status,200,JSON.stringify(view.body));
    const row=view.body.rows.find(x=>x.id==='bank-0');assert.ok(row);assert.deepEqual([row.entityTag.nature,row.entityTag.sourceNature,row.entityTag.sourceConflict,row.ownershipUnresolved],['PERSONAL','SAMAST',true,true]);assert.equal(view.body.canFinalizeTransactions,false);assert.ok(view.body.unresolved>0);
    const finalized=invoke('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId,deferClosingBalance:true}});assert.equal(finalized.status,409,JSON.stringify(finalized.body));assert.match(finalized.body.error,/difference\(s\).*decision/i);
    const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.ok(after.bankReconciliationDrafts[draftId],'a conflicting draft must remain available for correction');assert.equal(Object.keys(after.bankStatements[account].transactions).length,0);
  }finally{if(baseline===null)fs.rmSync(expenseFile,{force:true});else fs.writeFileSync(expenseFile,baseline);}
});

test('7883 reconciliation UI shows an editable and audited entity tag',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/id="bankEntityTagEditor"/);
  assert.match(html,/id="bankEntityNature"[\s\S]*SAMAST[\s\S]*PERSONAL/);
  assert.match(html,/id="bankEntityReason"/);
  assert.match(html,/bankEntityTagMarkup\(row\)/);
  assert.match(html,/\/api\/expenses\/bank-statements\/retag/);
  assert.match(html,/reason:reason/);
});

test('PERSONAL-accounting admin can record Namita transfers while reconciling the shared 7883 statement',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(expenseFile)?fs.readFileSync(expenseFile,'utf8'):null,stored=baseline?JSON.parse(baseline):{},account='IndusInd Bank 7883',date='2098-08-25',permissions={personalAccounting:true};
  try{
    stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={transactions:{},imports:[]};delete stored.bankStatements['PERSONAL|'+account];
    stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};
    stored.bankReconciliationDrafts['BRD-7883-NAMITA-ASSIGN']={id:'BRD-7883-NAMITA-ASSIGN',account,nature:'SAMAST',transactions:[{date,description:'namitabhut UPI payment',reference:'023456831479',debit:0,credit:25500,balance:25500}],summary:{from:date,to:date,openingBalance:0,closingBalance:25500,totalDebits:0,totalCredits:25500,validated:true},resolutions:{},transactionOwnership:{'bank-0':{nature:'PERSONAL',reason:'Namita personal-account transfer',by:'prashant',at:date+'T10:00:00.000Z',source:'manual'}},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};
    stored.bankReconciliationDrafts['BRD-7883-NAMITA-INCOMING']={id:'BRD-7883-NAMITA-INCOMING',account,nature:'SAMAST',transactions:[{date:'2098-08-26',description:'Namita second transfer',reference:'NAMITA-12500',debit:0,credit:12500,balance:38000}],summary:{from:'2098-08-26',to:'2098-08-26',openingBalance:25500,closingBalance:38000,totalDebits:0,totalCredits:12500,validated:true},resolutions:{},transactionOwnership:{'bank-0':{nature:'PERSONAL',reason:'Namita personal-account transfer',by:'prashant',at:'2098-08-26T10:00:00.000Z',source:'manual'}},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};
    fs.writeFileSync(expenseFile,JSON.stringify(stored));

    const body={draftId:'BRD-7883-NAMITA-ASSIGN',rowId:'bank-0',action:'create_internal_transfer',otherNature:'PERSONAL',otherAccount:'Namita 5464',principalAmount:25500,chargeAmount:0,reason:'Transfer',remark:'Transfer'};
    const denied=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',username:'prashant',body});assert.equal(denied.status,403,'PERSONAL permission remains required');
    const resolved=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',username:'prashant',permissions,body});assert.equal(resolved.status,200,JSON.stringify(resolved.body));
    const savedAfterResolve=JSON.parse(fs.readFileSync(expenseFile,'utf8')),resolution=savedAfterResolve.bankReconciliationDrafts[body.draftId].resolutions['bank-0'];assert.deepEqual([resolution.otherNature,resolution.otherAccount,resolution.classification,resolution.postingNature],['PERSONAL','Namita 5464','internal_transfer','PERSONAL']);
    retainFinalizedFixtureRows(savedAfterResolve.bankReconciliationDrafts[body.draftId]);
    applyFinalizedInternalTransfers(savedAfterResolve.bankReconciliationDrafts[body.draftId],'prashant');applyFinalizedInternalTransfers(savedAfterResolve.bankReconciliationDrafts[body.draftId],'prashant');
    let after=JSON.parse(fs.readFileSync(expenseFile,'utf8')),created=after.transfers.filter(x=>x.reconciliationDraft===body.draftId);assert.equal(created.length,1,'finalization remains idempotent');assert.deepEqual([created[0].fromNature,created[0].fromAccount,created[0].toNature,created[0].toAccount,created[0].amount],['PERSONAL','Namita 5464','PERSONAL',account,25500]);assert.equal(created[0].bankStatementEvidence,true);assert.equal(created[0].bankReference,'023456831479');

    const incoming=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'admin',username:'prashant',permissions,body:{draftId:'BRD-7883-NAMITA-INCOMING',rowId:'bank-0',sourceKind:'internal',fromNature:'PERSONAL',fromAccount:'Namita 5464',classification:'internal_transfer',note:'Second Namita transfer'}});assert.equal(incoming.status,200,JSON.stringify(incoming.body));assert.deepEqual([incoming.body.transfer.fromNature,incoming.body.transfer.fromAccount,incoming.body.transfer.toNature,incoming.body.transfer.toAccount,incoming.body.transfer.amount],['PERSONAL','Namita 5464','PERSONAL',account,12500]);
    after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.ok(after.auditLog.some(x=>x.action==='BANK_CONFIRMED_TRANSFER_CREATED'&&x.subjectId===created[0].id));
  }finally{if(baseline===null)fs.rmSync(expenseFile,{force:true});else fs.writeFileSync(expenseFile,baseline);}
});

test('PERSONAL-accounting admin can record the Gagan/Namita reverse-direction transfer into 7883',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(expenseFile)?fs.readFileSync(expenseFile,'utf8'):null,stored=baseline?JSON.parse(baseline):{},sourceAccount='Namita 5464',destinationAccount='IndusInd Bank 7883',draftId='BRD-GAGAN-TO-7883',date='2098-08-27',permissions={personalAccounting:true};
  try{
    stored.bankStatements=stored.bankStatements||{};stored.bankStatements['PERSONAL|'+sourceAccount]={transactions:{},imports:[]};
    stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[draftId]={id:draftId,account:sourceAccount,nature:'PERSONAL',transactions:[{date,description:'GAGAN LAMB UPI/GAGAN LAMB/XX3742@ptyes/Sent using/INDUSIND B/315341668654',reference:'315341668654',debit:25500,credit:0,balance:24500}],summary:{from:date,to:date,openingBalance:50000,closingBalance:24500,totalDebits:25500,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};
    fs.writeFileSync(expenseFile,JSON.stringify(stored));

    const body={draftId,rowId:'bank-0',action:'create_internal_transfer',otherNature:'PERSONAL',otherAccount:destinationAccount,principalAmount:25500,chargeAmount:0,reason:'Transfer to IndusInd Bank 7883',remark:'Transfer to IndusInd Bank 7883'};
    const denied=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',username:'prashant',body});assert.equal(denied.status,403,'PERSONAL permission remains required for either transfer direction');
    const resolved=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',username:'prashant',permissions,body});assert.equal(resolved.status,200,JSON.stringify(resolved.body));
    const savedAfterResolve=JSON.parse(fs.readFileSync(expenseFile,'utf8')),resolution=savedAfterResolve.bankReconciliationDrafts[draftId].resolutions['bank-0'];assert.deepEqual([resolution.otherNature,resolution.otherAccount,resolution.classification,resolution.postingNature],['PERSONAL',destinationAccount,'internal_transfer','PERSONAL']);
    retainFinalizedFixtureRows(savedAfterResolve.bankReconciliationDrafts[draftId]);
    applyFinalizedInternalTransfers(savedAfterResolve.bankReconciliationDrafts[draftId],'prashant');applyFinalizedInternalTransfers(savedAfterResolve.bankReconciliationDrafts[draftId],'prashant');
    const after=JSON.parse(fs.readFileSync(expenseFile,'utf8')),created=after.transfers.filter(x=>x.reconciliationDraft===draftId);assert.equal(created.length,1,'repeated finalization must not duplicate the transfer');
    assert.deepEqual([created[0].fromNature,created[0].fromAccount,created[0].toNature,created[0].toAccount,created[0].amount],['PERSONAL',sourceAccount,'PERSONAL',destinationAccount,25500]);assert.equal(created[0].bankStatementEvidence,true);assert.equal(created[0].bankReference,'315341668654');
    assert.ok(after.auditLog.some(x=>x.action==='BANK_CONFIRMED_TRANSFER_CREATED'&&x.subjectId===created[0].id));
  }finally{if(baseline===null)fs.rmSync(expenseFile,{force:true});else fs.writeFileSync(expenseFile,baseline);}
});

test('bank-confirmed PERSONAL transfers cannot be created independently from both statement sides',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(expenseFile)?fs.readFileSync(expenseFile,'utf8'):null,stored=baseline?JSON.parse(baseline):{},sourceAccount='Namita 5464',destinationAccount='IndusInd Bank 7883',sourceDraftId='BRD-PERSONAL-TWIN-SOURCE',destinationDraftId='BRD-PERSONAL-TWIN-DESTINATION',date='2098-08-28',amount=25499,permissions={personalAccounting:true};
  try{
    stored.transfers=(stored.transfers||[]).filter(x=>x.date!==date);stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};
    stored.bankReconciliationDrafts[sourceDraftId]={id:sourceDraftId,account:sourceAccount,nature:'PERSONAL',transactions:[{date,description:'Transfer to Gagan personal 7883',reference:'TWIN-SOURCE-25499',debit:amount,credit:0,balance:1}],summary:{from:date,to:date,openingBalance:amount+1,closingBalance:1,totalDebits:amount,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',createdAt:'2098-08-28T09:00:00.000Z',createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};
    stored.bankReconciliationDrafts[destinationDraftId]={id:destinationDraftId,account:destinationAccount,nature:'SAMAST',transactions:[{date,description:'Transfer received from Namita personal account',reference:'TWIN-DEST-25499',debit:0,credit:amount,balance:amount}],summary:{from:date,to:date,openingBalance:0,closingBalance:amount,totalDebits:0,totalCredits:amount,validated:true},resolutions:{},transactionOwnership:{'bank-0':{nature:'PERSONAL',reason:'Verified PERSONAL transfer',by:'prashant',at:'2098-08-28T09:05:00.000Z',source:'manual'}},temporaryFile:'',createdAt:'2098-08-28T09:05:00.000Z',createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};
    fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const sourceBody={draftId:sourceDraftId,rowId:'bank-0',action:'create_internal_transfer',otherNature:'PERSONAL',otherAccount:destinationAccount,principalAmount:amount,chargeAmount:0,reason:'Verified transfer to 7883'};
    const staged=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',username:'prashant',permissions,body:sourceBody});assert.equal(staged.status,200,JSON.stringify(staged.body));
    const afterStage=JSON.parse(fs.readFileSync(expenseFile,'utf8')),transferCountAfterStage=(afterStage.transfers||[]).length;
    const duplicateStage=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',username:'prashant',permissions,body:{draftId:destinationDraftId,rowId:'bank-0',action:'create_internal_transfer',otherNature:'PERSONAL',otherAccount:sourceAccount,principalAmount:amount,chargeAmount:0,reason:'Same transfer seen in 7883'}});assert.equal(duplicateStage.status,409,JSON.stringify(duplicateStage.body));assert.match(duplicateStage.body.error,new RegExp('already pending.*'+sourceDraftId+'.*bank-0.*finish or undo','i'));

    let snapshot=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal((snapshot.transfers||[]).length,transferCountAfterStage,'the rejected mirror must not create a transfer');assert.equal(snapshot.bankReconciliationDrafts[destinationDraftId].resolutions['bank-0'],undefined,'the rejected mirror must not change its draft');assert.equal(snapshot.bankReconciliationDrafts[sourceDraftId].resolutions['bank-0'].action,'create_internal_transfer');
    snapshot.bankReconciliationDrafts[destinationDraftId].resolutions['bank-0']={action:'create_internal_transfer',otherNature:'PERSONAL',otherAccount:sourceAccount,classification:'internal_transfer',postingNature:'PERSONAL',principalAmount:amount,chargeAmount:0,reason:'Legacy twin decision',at:'2098-08-28T10:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(snapshot));
    const blockedFinalize=invoke('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:destinationDraftId,deferClosingBalance:true}});assert.equal(blockedFinalize.status,409,JSON.stringify(blockedFinalize.body));assert.match(blockedFinalize.body.error,new RegExp('already pending.*'+sourceDraftId+'.*bank-0.*nothing was posted','i'));
    retainFinalizedFixtureRows(snapshot.bankReconciliationDrafts[destinationDraftId]);
    let result=applyFinalizedInternalTransfers(snapshot.bankReconciliationDrafts[destinationDraftId],'prashant');assert.equal(result.created.length,0);assert.equal(result.blocked.length,1,'the later legacy twin loses deterministically');assert.match(result.blocked[0].error,new RegExp('already pending.*'+sourceDraftId+'.*bank-0.*finish or undo','i'));
    snapshot=JSON.parse(fs.readFileSync(expenseFile,'utf8'));retainFinalizedFixtureRows(snapshot.bankReconciliationDrafts[sourceDraftId]);result=applyFinalizedInternalTransfers(snapshot.bankReconciliationDrafts[sourceDraftId],'prashant');assert.equal(result.created.length,1,'the earlier legacy decision can finalize without deadlock');
    snapshot=JSON.parse(fs.readFileSync(expenseFile,'utf8'));result=applyFinalizedInternalTransfers(snapshot.bankReconciliationDrafts[destinationDraftId],'prashant');assert.equal(result.created.length,0);snapshot=JSON.parse(fs.readFileSync(expenseFile,'utf8'));const created=snapshot.transfers.filter(x=>x.date===date&&x.fromAccount===sourceAccount&&x.toAccount===destinationAccount);assert.equal(created.length,1,'fresh apply blocks the second bank side from posting another transfer');assert.match(result.blocked[0].error,new RegExp('already exists as '+created[0].id+'.*link existing '+created[0].id,'i'));
    delete snapshot.bankReconciliationDrafts[destinationDraftId].resolutions['bank-0'];const transferCountBeforeIncoming=snapshot.transfers.length;fs.writeFileSync(expenseFile,JSON.stringify(snapshot));
    const duplicateIncoming=invoke('POST','/api/expenses/bank-statements/create-incoming',{role:'admin',username:'prashant',permissions,body:{draftId:destinationDraftId,rowId:'bank-0',sourceKind:'internal',fromNature:'PERSONAL',fromAccount:sourceAccount,classification:'internal_transfer',note:'Attempted duplicate incoming transfer'}});assert.equal(duplicateIncoming.status,409,JSON.stringify(duplicateIncoming.body));assert.match(duplicateIncoming.body.error,new RegExp('already exists as '+created[0].id+'.*link existing '+created[0].id,'i'));
    snapshot=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(snapshot.transfers.length,transferCountBeforeIncoming,'the rejected incoming path must not duplicate the finalized transfer');assert.equal(snapshot.bankReconciliationDrafts[destinationDraftId].resolutions['bank-0'],undefined,'the destination row remains available to link the existing transfer');
  }finally{if(baseline===null)fs.rmSync(expenseFile,{force:true});else fs.writeFileSync(expenseFile,baseline);}
});

test('Owner transfers from business or Personal accounts into private Namita ledgers',()=>{
  const business=invoke('POST','/api/expenses/transfers',{role:'owner',body:{fromNature:'SANKI',fromAccount:'Tiana 0425',toNature:'PERSONAL',toAccount:'Namita 5464',classification:'inter_entity_loan',amount:1200,date:'2026-09-10',proof:'/api/expenses/photo/namita-0425.jpg',note:'Namita funds'}});
  assert.equal(business.status,200,JSON.stringify(business.body));assert.equal(business.body.transfer.classification,'owner_withdrawal');
  const personal=invoke('POST','/api/expenses/transfers',{role:'owner',body:{fromNature:'PERSONAL',fromAccount:'ICICI Bank 0992',toNature:'PERSONAL',toAccount:'Namita Cash',classification:'owner_withdrawal',amount:300,date:'2026-09-10',proof:'/api/expenses/photo/namita-cash.jpg',note:'Cash funds'}});
  assert.equal(personal.status,200,JSON.stringify(personal.body));assert.equal(personal.body.transfer.classification,'internal_transfer');
  const sourceLedger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Tiana 0425'}}).body;
  const namitaLedger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'PERSONAL',account:'Namita 5464'}}).body;
  assert.ok(sourceLedger.entries.some(x=>x.id===business.body.transfer.id&&x.debit===1200));
  assert.ok(namitaLedger.entries.some(x=>x.id===business.body.transfer.id&&x.credit===1200));
  assert.equal(invoke('GET','/api/expenses/account-ledger',{role:'admin',query:{nature:'PERSONAL',account:'Namita 5464'}}).status,403);
});

test('finalizing one reconciliation period preserves other unfinished periods',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),now=new Date().toISOString();
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};
  ['BRD-PERSONAL-CURRENT','BRD-PERSONAL-OLDER'].forEach((id,i)=>{stored.bankReconciliationDrafts[id]={id,account:'Namita 5464',nature:'PERSONAL',transactions:[],summary:{from:'2026-08-01',to:'2026-08-27',openingBalance:0,closingBalance:0,totalDebits:0,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',originalName:'personal.csv',fileHash:'hash-'+i,createdAt:now,createdBy:'owner-user',expiresAt:'2099-01-01T00:00:00.000Z'};});
  fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const finalized=invoke('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:'BRD-PERSONAL-CURRENT'}});
  assert.equal(finalized.status,200);assert.equal(finalized.body.summary,undefined);
  const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));
  assert.equal(Object.values(after.bankReconciliationDrafts).filter(x=>x.account==='Namita 5464'&&x.nature==='PERSONAL').length,1);
  assert.ok(after.bankReconciliationDrafts['BRD-PERSONAL-OLDER']);
  assert.equal(after.bankStatements['PERSONAL|Namita 5464'].reconciledThrough,'2026-08-27');
  const view=invoke('GET','/api/expenses/bank-statements',{role:'owner',query:{nature:'PERSONAL',account:'Namita 5464'}});
  assert.equal(view.body.draft.draftId,'BRD-PERSONAL-OLDER');assert.equal(view.body.draftOptions.length,1);assert.equal(view.body.updatedThrough,'2026-08-27');
});

test('personal bank reconciliation UI uses Owner-only entity accounts and clears finalized actions',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/function bankAccountsForNature\(nature\)/);
  assert.match(html,/id="bs_nature"/);
  assert.match(html,/bankAccountsByNature/);
  assert.match(html,/nature=bankNature/);
  assert.match(html,/selected account is automatic/);
  assert.match(html,/bank-statements\?nature='\+encodeURIComponent\(nature\)/);
  assert.match(html,/bankDraftId='';bankReconView=null;el\('bs_finalize'\)\.style\.display='none';el\('bs_discard'\)\.style\.display='none';host\.innerHTML=ReconciliationStatus\.bankSaved\(d\)/);
  assert.match(html,/Reconciliation history/);
  assert.match(html,/Statement period: /);
  assert.match(html,/Finalized: /);
  assert.doesNotMatch(html,/Reconciled through '\+\(d\.lastReconciliation\.through/);
  assert.match(html,/bs_history/);
  assert.match(html,/Decision and actual reason/);
  assert.match(html,/Open original statement/);
  assert.match(html,/Export CSV/);
  assert.match(html,/Review \/ Resolve/);
  assert.match(html,/Remark \/ action performed/);
  assert.match(html,/Only actions valid for this reconciliation result are shown/);
  assert.match(html,/Link existing transaction/);
  assert.match(html,/split_allocation/);
  assert.match(html,/Connected transfer references/);
  assert.match(html,/Other receipt description/);
  assert.match(html,/Link existing/);
  assert.match(html,/Undo decision/);
  assert.match(html,/Reconciliation-period remark/);
  assert.match(html,/Particulars — required/);
  assert.match(html,/sankiBankReconForm/);
  assert.match(html,/Switching tabs will not remove it/);
  assert.match(html,/Discard temporary preview/);
  assert.match(html,/bank-statements\/discard-draft/);
  assert.doesNotMatch(html,/resolvePaytmSettlement/);
  assert.doesNotMatch(html,/Record missing bank transaction/);
  assert.doesNotMatch(html,/>Paytm settlement<\/button>/);
});

test('stored bank statements can only be opened through an authorised reconciliation account',()=>{
  assert.ok(router.stack.some(x=>x.route&&x.route.path==='/api/expenses/bank-statements/file/:id'&&x.route.methods.get));
});

test('PDF and image OCR statement text uses the same normalized bank rows', () => {
  const rows=parseBankStatementText('24/08/2026 UPI reimbursement UTR720 720.00 0.00 1527.00\n25/08/2026 Customer receipt UTR500 0.00 500.00 2027.00');
  assert.deepEqual(rows.map(x=>({date:x.date,debit:x.debit,credit:x.credit,balance:x.balance})),[
    {date:'2026-08-24',debit:720,credit:0,balance:1527},
    {date:'2026-08-25',debit:0,credit:500,balance:2027}
  ]);
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/\.pdf,.png,.jpg,.jpeg,.webp/);
  const telegram=fs.readFileSync(path.join(__dirname,'..','modules','telegram.js'),'utf8');
  assert.match(telegram,/callback_data:'am:bank'/);
  assert.match(telegram,/Temporary statement preview ready/);
  assert.match(telegram,/Nothing has been stored in the official bank history/);
});

test('Axis Bank PDF text ignores the statement-period header and validates the transaction table', () => {
  const text='Account Statement Report\nStatement of Axis Bank Account No : XXXX3448 for the period ( From : 22/08/2026 To : 25/08/2026 )\nOpening Balance: INR 47,844.86\nS.NOTransaction\nDate\n(dd/mm/yyyy)\nValue Date\n(dd/mm/yyyy)\nParticularsAmount(INR)Debit/CreditBalance(INR)Cheque\nNumber\nBranch Name(SOL)\n122/08/202622/08/2026\nIFT/PB0307710755/PAYTM PAYMENTS SERVICES LIMITED/2/\n14,755.36CR62,600.22 (100)\n222/08/202622/08/2026GST @18% on BNA Convenience Chrgs\n45.00DR62,555.22 (4820)\n322/08/202622/08/2026BNA Convenience Chrgs\n250.00DR62,305.22 (4820)\n422/08/202622/08/2026\nINB/IFT/REDACTED/TPARTY TRANSFER\n2,247.00DR60,058.22 (4820)\n524/08/202624/08/2026\nINB/IFT/REDACTED/TPARTY TRANSFER\n3,341.00DR56,717.22 (4820)\n6TRANSACTION TOTAL DR/CR\n5,883.00/14,755.36\nClosing Balance: INR 56,717.22';
  const rows=parseBankStatementText(text);
  assert.equal(rows.length,5);
  assert.deepEqual(rows.map(x=>[x.date,x.debit,x.credit,x.balance]),[
    ['2026-08-22',0,14755.36,62600.22],['2026-08-22',45,0,62555.22],['2026-08-22',250,0,62305.22],['2026-08-22',2247,0,60058.22],['2026-08-24',3341,0,56717.22]
  ]);
  assert.equal(rows.statementSummary.validated,true);
  assert.equal(rows.statementSummary.closingBalance,56717.22);
});

test('Axis Bank PDF keeps a credit when amount, CR and balance are separated', () => {
  const text=`Account Statement Report
Statement of Axis Bank Account No : XXXX3448 for the period ( From : 22/08/2026 To : 02/09/2026 )
Opening Balance: INR 71,262.40
S.NOTransaction
Date
(dd/mm/yyyy)
Value Date
(dd/mm/yyyy)
ParticularsAmount(INR)Debit/CreditBalance(INR)Cheque
Number
Branch Name(SOL)
101/09/202601/09/2026
UPI/P2A/123456789012/CUSTOMER PAYMENT
12,700.00 CR 83,962.40 (100)
1TRANSACTION TOTAL DR/CR
0.00/12,700.00
Closing Balance: INR 83,962.40`;
  const rows=parseBankStatementText(text);
  assert.equal(rows.length,1);
  assert.deepEqual(rows.map(x=>[x.date,x.debit,x.credit,x.balance]),[['2026-09-01',0,12700,83962.4]]);
  assert.equal(rows.statementSummary.validated,true);
});

test('Axis Bank PDF reads transactions after repeated headers on later pages', () => {
  const text=`Account Statement Report
Statement of Axis Bank Account No : 926020000243448 for the period ( From : 22/08/2026 To : 02/09/2026 )
Opening Balance: INR 47,844.86
S.NOTransaction
Date
(dd/mm/yyyy)
Value Date
(dd/mm/yyyy)
ParticularsAmount(INR)Debit/CreditBalance(INR)Cheque
Number
Branch Name(SOL)
122/08/202622/08/2026
PAYTM PAYMENTS
14,755.36CR62,600.22 (100)
222/08/202622/08/2026BNA Convenience Chrgs
250.00DR62,350.22 (4820)
S.NOTransaction
Date
(dd/mm/yyyy)
Value Date
(dd/mm/yyyy)
ParticularsAmount(INR)Debit/CreditBalance(INR)Cheque
Number
Branch Name(SOL)
302/09/202602/09/2026
SELF CASH DEP/BNA/DPRH304601/4409/020926/WEST DE
21,612.18CR83,962.40 (4820)
4TRANSACTION TOTAL DR/CR
250.00/36,367.54
Closing Balance: INR 83,962.40`;
  const rows=parseBankStatementText(text);
  assert.equal(rows.length,3);
  assert.deepEqual(rows.map(x=>[x.row,x.date,x.debit,x.credit,x.balance]),[
    [1,'2026-08-22',0,14755.36,62600.22],
    [2,'2026-08-22',250,0,62350.22],
    [3,'2026-09-02',0,21612.18,83962.4]
  ]);
  assert.deepEqual(rows.statementSummary,{format:'Axis Bank PDF',accountLast4:'3448',from:'2026-08-22',to:'2026-09-02',openingBalance:47844.86,closingBalance:83962.4,totalDebits:250,totalCredits:36367.54,validated:true});
});

test('Axis salary-account PDF reads the declared period and every debit and credit column',()=>{
  const text=`Statement of Axis Account No: 925010025223645 for the period (From: 22-08-2026 To: 28-08-2026)
Tran DateChq NoParticularsDebitCreditBalanceInit.
Br
OPENING BALANCE 5090.00
22-08-2026UPI/P2A/660007395196/SANJAN SI/KKBK/UPI/ 2000.00 7090.001101
22-08-2026 UPI/P2A/623409923274/CHANDER PRAKASH /UPI/FEDERAL BANK 6090.00 1000.001101
28-08-2026 UPI/P2M/624031462183/Vaibhav Filling Stati/UPI/YES BANK LIMITED YBS 967.08 32.921101
TRANSACTION TOTAL 7057.08 2000.00
CLOSING BALANCE 32.92`;
  const rows=parseBankStatementText(text);
  assert.equal(rows.length,3);
  assert.deepEqual(rows.map(x=>({date:x.date,debit:x.debit,credit:x.credit,balance:x.balance})),[
    {date:'2026-08-22',debit:0,credit:2000,balance:7090},
    {date:'2026-08-22',debit:6090,credit:0,balance:1000},
    {date:'2026-08-28',debit:967.08,credit:0,balance:32.92}
  ]);
  assert.deepEqual(rows.statementSummary,{format:'Axis Bank salary-account PDF',from:'2026-08-22',to:'2026-08-28',openingBalance:5090,closingBalance:32.92,totalDebits:7057.08,totalCredits:2000,validated:true});
});

test('ICICI detailed statement preserves its transaction fields and negative balances', () => {
  const text=`Detailed
Statement
Name:TIANA TRADERSA/C Branch:DELHI VIKASPURI C FIVE
Branch Address:ICICI BANK LTD C 5 VIKASPURI DELHI
A/C No:194405000425A/C Type:CAA
Transaction Period:From 22/08/2026 To 29/08/2026IFSC Code:ICIC0005613
Sl
No
Tran
Id
Value
Date
Transaction
Date
Transaction
Posted
Date
Cheque no /
Ref No
Transaction
Remarks
Withdrawal (Dr)
Deposit
(Cr)
Balance
1S1616
9495
27/Aug/2
026
27/Aug/202627/08/2026
08:27:36 PM
INF/INFT/045660500
511/GAGANLAMBA
2,99,000.
00
-
24,47,837
.66
Page Total
Opening Bal:-21,48,837.66
Withdrawls:2,99,000.00
Deposits:0.00
Closing Bal:-24,47,837.66
Legends Used in Account Statement
ICICI BANK LTD`;
  const rows=parseBankStatementText(text);
  assert.equal(rows.length,1);
  assert.deepEqual({date:rows[0].date,reference:rows[0].reference,debit:rows[0].debit,credit:rows[0].credit,balance:rows[0].balance},{date:'2026-08-27',reference:'S16169495',debit:299000,credit:0,balance:-2447837.66});
  assert.match(rows[0].description,/INF\/INFT\/045660500 511\/GAGANLAMBA/);
  assert.deepEqual(rows.statementSummary,{format:'ICICI Bank PDF',from:'2026-08-22',to:'2026-08-29',openingBalance:-2148837.66,closingBalance:-2447837.66,totalDebits:299000,totalCredits:0,validated:true});
});

test('ICICI corporate Transactions List reads amounts and the balance printed above each row',()=>{
  const text=`DETAILED STATEMENT
Transactions List - -TIANA TRADERS (INR) - 194405000425
No.Transaction ID
Value DateTxn Posted DateChequeNo.DescriptionCr/DrTransaction
Amount(INR)
Available
Balance(INR)
 -24,71,448.66
1
S7248706201/09/202602/09/2026 03:29:19 AM
-
194405000425:Int.Coll:03-08-2026 to 01-09-2026
DR 23,611.00
 -25,21,448.66
2S4955605
04/09/2026
04/09/2026 08:19:55 PM-INF/INFT/045757592051/GAGANLAMBA
DR 50,000.00
 -24,21,448.66
3
S9123634212/09/2026
12/09/2026 03:57:30 PM-
UPI/SB ENTERPR/XX8052@axl/Payment fr/HDFC BANK/020368092630
CR 1,00,000.00`;
  const rows=parseBankStatementText(text);
  assert.deepEqual(rows.map(x=>({date:x.date,reference:x.reference,debit:x.debit,credit:x.credit,balance:x.balance})),[
    {date:'2026-09-01',reference:'S72487062',debit:23611,credit:0,balance:-2471448.66},
    {date:'2026-09-04',reference:'S4955605',debit:50000,credit:0,balance:-2521448.66},
    {date:'2026-09-12',reference:'S91236342',debit:0,credit:100000,balance:-2421448.66}
  ]);
  assert.deepEqual(rows.statementSummary,{format:'ICICI Bank corporate PDF',accountLast4:'0425',from:'2026-09-01',to:'2026-09-12',openingBalance:-2447837.66,closingBalance:-2421448.66,totalDebits:73611,totalCredits:100000,validated:true});
});

test('ICICI credit-card PDF rows reconcile to the declared total amount due',()=>{
  const rows=parseBankStatementText(`CREDIT CARD STATEMENT
STATEMENT DATE
September 11, 2026
Total Amount due
\`27,659.64
Date SerNo. Transaction Details Reward Points Intl.# amount Amount (in\`)
27/08/2026 14055149423 INFINITY PAYMENT RECEIVED, THANK YOU 0 2,98,799.31 CR
10/08/2026 13962111644 FACEBOOK SI GURGAON IN 134 6,736.62
16/08/2026 13998355244 OPENAI CHATGPT SUBSCR SAN 796 19,900.00
Statement period : August 12, 2026 to September 11, 2026`);
  assert.deepEqual(rows.map(x=>({date:x.date,reference:x.reference,debit:x.debit,credit:x.credit,balance:x.balance})),[
    {date:'2026-08-10',reference:'13962111644',debit:6736.62,credit:0,balance:306558.95},
    {date:'2026-08-16',reference:'13998355244',debit:19900,credit:0,balance:326458.95},
    {date:'2026-08-27',reference:'14055149423',debit:0,credit:298799.31,balance:27659.64}
  ]);
  assert.deepEqual(rows.statementSummary,{format:'ICICI Bank credit-card PDF',from:'2026-08-12',to:'2026-09-11',openingBalance:299822.33,closingBalance:27659.64,totalDebits:26636.62,totalCredits:298799.31,validated:true,accountType:'credit_card'});
});

test('HDFC protected-card text uses transaction amounts and preserves statement rounding',()=>{
  const rows=parseBankStatementText(`HDFC Bank Credit Cards GSTIN: 33AAACH2702H2Z6
Credit Card No.
457262XXXXXX7376
PAYMENTS/CREDITS RECEIVED PURCHASES/DEBIT FINANCE CHARGES
29/08/2026| 14:18RAZ*Facebook IndiaGurugram C 3.00
29/08/2026| 00:00RAZ*Facebook IndiaGurugram (Ref# VT262430075029050000031)+  C 1.00
Page total C64,724.24
C0.00C1.00C3.00C0.00
TOTAL AMOUNT DUE C1.99
Billing Period
22 Aug, 2026 - 21 Sep, 2026`);
  assert.deepEqual(rows.map(x=>({date:x.date,reference:x.reference,debit:x.debit,credit:x.credit,balance:x.balance})),[
    {date:'2026-08-29',reference:'',debit:3,credit:0,balance:3},
    {date:'2026-08-29',reference:'VT262430075029050000031',debit:0,credit:1,balance:2},
    {date:'2026-09-21',reference:'HDFC-ROUNDING-20260921',debit:0,credit:.01,balance:1.99}
  ]);
  assert.deepEqual(rows.statementSummary,{format:'HDFC Bank credit-card PDF',accountLast4:'7376',from:'2026-08-22',to:'2026-09-21',openingBalance:0,closingBalance:1.99,totalDebits:3,totalCredits:1.01,declaredPurchases:3,declaredCredits:1,financeCharges:0,roundingAdjustment:.01,validated:true,accountType:'credit_card'});
  assert.equal(rows.at(-1).statementGenerated,true);
});

test('ICICI 0425 one-time opening remains exact to paise from 22 August 2026',()=>{
  const balances=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI',from:'2026-08-22',to:'2026-08-22'}}).body;
  const account=balances.accounts.find(x=>x.name==='Tiana 0425');
  assert.equal(account.opening,-2148837.66);
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Tiana 0425',from:'2026-08-22',to:'2026-08-22'}}).body;
  assert.equal(ledger.entries.find(x=>x.kind==='opening').credit,-2148837.66);
  const stored=JSON.parse(fs.readFileSync(path.join(tempDir,'expenses.json'),'utf8'));
  assert.equal(stored.openingBalanceDates['Tiana 0425'],'2026-08-22');
  assert.ok(stored.oneTimeMigrations['icici-0425-opening-2026-08-22-negative-2148837-66']);
});

test('legacy ICICI 0425 reconciliation history uses the statement-declared period',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),original=JSON.parse(fs.readFileSync(expenseFile,'utf8')),stored=JSON.parse(JSON.stringify(original));
  delete stored.oneTimeMigrations['icici-0425-reconciliation-period-2026-08-22-to-2026-08-29'];
  stored.bankStatements=stored.bankStatements||{};
  stored.bankStatements['Tiana 0425']={transactions:{one:{id:'BTX-ICICI-ONE',date:'2026-08-27',debit:299000,credit:0,balance:-2447837.66}},reconciledThrough:'2026-08-27',lastReconciliation:{through:'2026-08-27',closingBalance:-2447837.66},imports:[{id:'BST-1788012502554',from:'2026-08-27',to:'2026-08-27',statementSummary:{format:'ICICI Bank PDF',from:'2026-08-27',to:'2026-08-27',openingBalance:-2148837.66,closingBalance:-2447837.66}}]};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));
  invoke('GET','/api/expenses/config',{role:'owner'});
  const repaired=JSON.parse(fs.readFileSync(expenseFile,'utf8')),book=repaired.bankStatements['Tiana 0425'],record=book.imports[0];
  assert.deepEqual({from:record.from,to:record.to,summaryFrom:record.statementSummary.from,summaryTo:record.statementSummary.to,reconciledThrough:book.reconciledThrough,lastThrough:book.lastReconciliation.through},{from:'2026-08-22',to:'2026-08-29',summaryFrom:'2026-08-22',summaryTo:'2026-08-29',reconciledThrough:'2026-08-29',lastThrough:'2026-08-29'});
  assert.equal(repaired.oneTimeMigrations['icici-0425-reconciliation-period-2026-08-22-to-2026-08-29'].result,'corrected');
  fs.writeFileSync(expenseFile,JSON.stringify(original));
});

test('legacy finalized payments without approvedAt remain visible in their account ledger', () => {
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8'));
  stored.expenses['EX-LEGACY-240']={id:'EX-LEGACY-240',date:'2026-08-22',nature:'SANKI',status:'paid',vendor:'Legacy vendor',particulars:'Legacy bill',amount:240,paidAmount:240,account:'Prashant Axis 3645',payments:[{id:'PAY-001',amount:240,date:'2026-08-22',account:'Prashant Axis 3645',proof:'/api/expenses/photo/legacy-240.jpg',paidBy:'prashant'}]};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Prashant Axis 3645',from:'2026-08-01',to:'2026-08-31'}}).body;
  assert.ok(ledger.entries.some(x=>x.id==='EX-LEGACY-240/PAY-001'&&x.debit===240));
  const spending=invoke('GET','/api/expenses/spending-dashboard',{role:'owner',query:{nature:'SANKI',account:'Prashant Axis 3645',from:'2026-08-01',to:'2026-08-31'}}).body;
  assert.ok(spending.payments.some(x=>x.id==='EX-LEGACY-240'&&x.amount===240));
  const filtered=invoke('GET','/api/expenses/list',{role:'owner',query:{nature:'SANKI',payingAccount:'Prashant Axis 3645'}}).body;
  assert.ok(filtered.expenses.some(x=>x.id==='EX-LEGACY-240'));
  const excluded=invoke('GET','/api/expenses/list',{role:'owner',query:{nature:'SANKI',payingAccount:'Tiana 0425'}}).body;
  assert.ok(!excluded.expenses.some(x=>x.id==='EX-LEGACY-240'));
});

test('paying-account expense totals reconcile to ledger movements by payment date', () => {
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8'));
  stored.expenses['EX-SPLIT-ACCOUNT']={id:'EX-SPLIT-ACCOUNT',date:'2026-08-20',nature:'SANKI',status:'paid',vendor:'Split account vendor',particulars:'Split payment',amount:1000,paidAmount:1000,approvedAt:'2026-08-20T10:00:00.000Z',billPhoto:'/api/expenses/photo/split.jpg',payments:[
    {id:'PAY-3645',amount:300,date:'2026-08-24',account:'Prashant Axis 3645',proof:'/api/expenses/photo/3645.jpg',paidBy:'prashant'},
    {id:'PAY-OTHER',amount:700,date:'2026-08-23',account:'Tiana 0425',proof:'/api/expenses/photo/other.jpg',paidBy:'prashant'}
  ]};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const filtered=invoke('GET','/api/expenses/list',{role:'owner',query:{nature:'SANKI',payingAccount:'Prashant Axis 3645',from:'2026-08-24',to:'2026-08-24'}}).body;
  const row=filtered.expenses.find(x=>x.id==='EX-SPLIT-ACCOUNT');
  assert.equal(row.payingAccountAmount,300);
  assert.equal(filtered.totals.all,300);
  assert.equal(filtered.totals.paid,300);
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Prashant Axis 3645',from:'2026-08-24',to:'2026-08-24'}}).body;
  assert.equal(ledger.entries.find(x=>x.id==='EX-SPLIT-ACCOUNT/PAY-3645').debit,300);
});

test('a cross-entity expense appears in the ledger of the account that paid it', () => {
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8'));
  stored.expenses['EX-CROSS-240']={id:'EX-CROSS-240',date:'2026-08-22',nature:'SAMAST',status:'paid',vendor:'Geeta Poojan Bhandar',particulars:'Cross-entity payment',amount:240,paidAmount:240,approvedAt:'2026-08-22T10:00:00.000Z',billPhoto:'/api/expenses/photo/cross-240.jpg',payments:[{id:'PAY-240',amount:240,date:'2026-08-22',account:'Prashant Axis 3645',proof:'/api/expenses/photo/pay-240.jpg',paidBy:'prashant'}]};
  stored.expenses['EX-CROSS-PERSONAL-125']={id:'EX-CROSS-PERSONAL-125',date:'2026-08-22',nature:'PERSONAL',status:'paid',vendor:'Personal purchase',particulars:'Owner expense paid through company account',amount:125,paidAmount:125,approvedAt:'2026-08-22T11:00:00.000Z',billPhoto:'/api/expenses/photo/personal-125.jpg',payments:[{id:'PAY-125',amount:125,date:'2026-08-22',account:'Prashant Axis 3645',proof:'/api/expenses/photo/pay-125.jpg',paidBy:'owner-user'}]};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Prashant Axis 3645',from:'2026-08-01',to:'2026-08-31'}}).body;
  const movement=ledger.entries.find(x=>x.id==='EX-CROSS-240/PAY-240');
  assert.equal(movement.debit,240);
  assert.match(movement.description,/\[SAMAST\]/);
  const samastOnly=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Prashant Axis 3645',expenseNature:'SAMAST',from:'2026-08-01',to:'2026-08-31'}}).body;
  assert.ok(samastOnly.entries.some(x=>x.id==='EX-CROSS-240/PAY-240'));
  const personalOnly=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Prashant Axis 3645',expenseNature:'PERSONAL',from:'2026-08-01',to:'2026-08-31'}}).body;
  assert.ok(!personalOnly.entries.some(x=>x.id==='EX-CROSS-240/PAY-240'));
  const adminLedger=invoke('GET','/api/expenses/account-ledger',{role:'admin',query:{nature:'SANKI',account:'Prashant Axis 3645',from:'2026-08-01',to:'2026-08-31'}}).body;
  const redactedPersonal=adminLedger.entries.find(x=>x.id==='EX-CROSS-PERSONAL-125/PAY-125');assert.equal(redactedPersonal.debit,125);assert.equal(redactedPersonal.privacyRedacted,true);assert.match(redactedPersonal.description,/private details restricted/);assert.doesNotMatch(redactedPersonal.description,/Personal purchase/);assert.equal(redactedPersonal.proof,'');
  const balances=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI',from:'2026-08-01',to:'2026-08-31'}}).body;
  assert.ok(balances.accounts.find(x=>x.name==='Prashant Axis 3645').spent>=240);
  const refreshed=JSON.parse(fs.readFileSync(expenseFile,'utf8'));refreshed.bankReconciliationDrafts=refreshed.bankReconciliationDrafts||{};refreshed.bankReconciliationDrafts['BRD-CROSS-240']={id:'BRD-CROSS-240',account:'Prashant Axis 3645',nature:'SANKI',transactions:[{date:'2026-08-22',description:'UPI payment to Geeta Poojan Bhandar',reference:'623412221042',debit:240,credit:0,balance:125},{date:'2026-08-22',description:'Personal purchase',reference:'PERSONAL125',debit:125,credit:0,balance:0}],summary:{from:'2026-08-22',to:'2026-08-22',openingBalance:365,closingBalance:0,totalDebits:365,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};fs.writeFileSync(expenseFile,JSON.stringify(refreshed));
  const reconciliation=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'admin',body:{draftId:'BRD-CROSS-240',account:'Prashant Axis 3645'}}).body;
  assert.ok(reconciliation.rows.some(x=>x.status==='matched'&&x.bank&&x.app&&x.app.id==='EX-CROSS-240/PAY-240'));
  assert.ok(reconciliation.rows.some(x=>x.status==='matched'&&x.bank&&x.app&&x.app.id==='EX-CROSS-PERSONAL-125/PAY-125'));
});

test('bank payment can split between a current expense and a paid pre-system vendor opening balance', () => {
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),baseline=JSON.parse(JSON.stringify(stored));
  stored.vendorsByNature.SAMAST.fnp={name:'FNP',notes:''};
  stored.expenses['EX-FNP-100']={id:'EX-FNP-100',date:'2026-08-22',nature:'SAMAST',status:'paid',vendor:'FNP',particulars:'Flowers for 22 August',ledger:'Flowers',amount:100,paidAmount:100,approvedAt:'2026-08-22T10:00:00.000Z',billPhoto:'/api/expenses/photo/fnp.jpg',payments:[{id:'PAY-001',amount:100,date:'2026-08-22',account:'Prashant Axis 3645',proof:'/api/expenses/photo/fnp-payment.jpg',paidBy:'prashant'}]};
  const draft={id:'BRD-FNP-OPENING',account:'Prashant Axis 3645',nature:'SANKI',transactions:[{date:'2026-08-22',description:'UPI payment to Ferns n petals',reference:'623499417992',debit:300,credit:0,balance:1000}],summary:{from:'2026-08-22',to:'2026-08-22',openingBalance:1300,closingBalance:1000,totalDebits:300,totalCredits:0,validated:true},resolutions:{},temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'prashant',expiresAt:'2099-01-01T00:00:00.000Z'};
  stored.bankReconciliationDrafts['BRD-FNP-OPENING']=draft;fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const resolved=invoke('POST','/api/expenses/bank-statements/resolve',{role:'admin',body:{draftId:draft.id,rowId:'bank-0',action:'opening_vendor_payable_split',appId:'EX-FNP-100/PAY-001',principalAmount:100,openingPayableAmount:200,vendor:'FNP',preSystemDates:'2026-08-20, 2026-08-21',reason:'Opening payable for flowers from 20 and 21 August; paid with 22 August expense',remark:'Split current expense and pre-system balance'}});
  assert.equal(resolved.status,200,JSON.stringify(resolved.body));assert.equal(resolved.body.rows.find(x=>x.id==='bank-0').status,'resolved');assert.equal(resolved.body.rows.find(x=>x.app&&x.app.id==='EX-FNP-100/PAY-001').status,'resolved');
  const afterResolve=JSON.parse(fs.readFileSync(expenseFile,'utf8')),savedDraft=afterResolve.bankReconciliationDrafts[draft.id];afterResolve.bankStatements['Prashant Axis 3645']={transactions:{fnp:{id:'BTX-FNP-300',date:'2026-08-22',description:'UPI payment to Ferns n petals',reference:'623499417992',debit:300,credit:0,balance:1000}},imports:[]};fs.writeFileSync(expenseFile,JSON.stringify(afterResolve));
  retainFinalizedFixtureRows(savedDraft);
  applyFinalizedOpeningVendorPayables(savedDraft,'prashant');
  const finalized=JSON.parse(fs.readFileSync(expenseFile,'utf8')),opening=finalized.vendorOpeningPayables.find(x=>x.reconciliationDraft===draft.id);
  assert.equal(opening.nature,'SAMAST');assert.equal(opening.amount,200);assert.equal(opening.paidAmount,200);assert.equal(opening.status,'paid');assert.equal(opening.bankTransactionId,'BTX-FNP-300');assert.equal(finalized.reconciliationExpenses.some(x=>x.reconciliationDraft===draft.id),false);
  const vendors=invoke('GET','/api/expenses/vendors',{role:'owner',query:{nature:'SAMAST',search:'FNP',from:'2026-08-22',to:'2026-08-22'}}).body.vendors,book=vendors.find(x=>x.name==='FNP');assert.equal(book.billed,300);assert.equal(book.paid,300);assert.equal(book.outstanding,0);assert.ok(book.entries.some(x=>x.source==='opening_vendor_payable'));
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Prashant Axis 3645',from:'2026-08-22',to:'2026-08-22'}}).body.entries;assert.equal(ledger.find(x=>x.id==='EX-FNP-100/PAY-001').debit,100);assert.equal(ledger.find(x=>x.id===opening.adjustmentId).debit,200);
  fs.writeFileSync(expenseFile,JSON.stringify(baseline));
});

test('reconciliation UI offers the pre-system vendor payable split with an audit remark', () => {
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/Split: current expense \+ pre-system vendor payable/);assert.match(html,/opening_vendor_payable_split/);assert.match(html,/Pre-system opening payable/);assert.match(html,/does not enter the current-period Results/);
});

test('new accounting UI defaults to current month, uses compact rows and opens proofs in-page', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'public', 'expenses.html'), 'utf8');
  assert.match(html, /function monthStart\(\)/);
  assert.match(html, /id="sd_from" value="'\+monthStart\(\)/);
  assert.match(html, /id="vf_from" value="'\+monthStart\(\)/);
  assert.match(html, /id="cf_from" value="'\+monthStart\(\)/);
  assert.match(html, /id="rf_from" value="'\+monthStart\(\)/);
  assert.match(html, /id="rf_nature"><option value="">All<\/option>/);
  assert.match(html, /id="rf_status"><option value="" selected>All<\/option>/);
  assert.match(html, /Transaction ref:/);
  assert.match(html, /nature='\+encodeURIComponent\(el\('rf_nature'\)\.value\)/);
  assert.match(html, /id="rv_from" value="'\+monthStart\(\)/);
  assert.match(html, /id="proofViewer" class="proof-viewer"/);
  assert.match(html, /window\.viewProof=function/);
  assert.match(html, /matches\('img\.thumb'\)/);
  assert.match(html, /\.claim-card summary \{ padding:3px 7px/);
  assert.doesNotMatch(html, /fmt\(approvedNow\)\+' now/);
  assert.match(html,/canEditFinancials=cfg\.canEditExpenseFinancials===true/);
  assert.match(html,/\['editAmount','editTotal','editRequested'\]\.forEach\(function\(x\)\{el\(x\)\.disabled=locked\|\|!canEditFinancials/);
  assert.match(html,/el\(x\)\.title=locked\?'Locked for every role: this payment is reconciled\.'/);
  assert.match(html,/Manage expense financial-edit permission is required to change amounts/);
  assert.match(html,/<label>Paying account<\/label><select id="lf_account">/);
  assert.match(html,/payingAccount='\+encodeURIComponent/);
  assert.match(html,/var claimantName=e\.claimant\|\|e\.createdBy/);
  assert.match(html,/var payingAccounts=Array\.from\(new Set/);
  assert.match(html,/class="claim-row-meta">'\+esc\(claimantName\)\+' │ '\+esc\(payingAccountLabel\)/);
  assert.match(html,/recordedPaymentWithProof=\(e\.payments\|\|\[\]\)\.slice\(\)\.reverse\(\)\.find/);
  assert.match(html,/function reimbursementAccountOptions\(\)/);
  assert.match(html,/Select actual paying account/);
  assert.match(html,/String\(nature\|\|'SANKI'\)\.trim\(\)\.toUpperCase\(\)/);
  assert.match(html,/function populateVendorPayAccounts\(nature,refreshIfEmpty\)/);
  assert.match(html,/populatePaymentSource\(e\.nature\|\|'SANKI',true\)/);
  assert.match(html,/Refreshing paying accounts/);
  assert.match(html,/<label>Expense entity<\/label><select id="lg_expense_nature"><option value="">All<\/option>/);
  assert.match(html,/expenseNature=el\('lg_expense_nature'\)\.value/);
  assert.match(html,/expenseNature='\+encodeURIComponent\(expenseNature\)/);
  assert.match(html,/id="editPayingAccount"/);
  assert.match(html,/financial\.paymentAccount=el\('editPayingAccount'\)\.value/);
  assert.match(html,/some\(function\(p\)\{return !p\.personalFunds;\}\)\)financial\.paymentAccount/);
});

test('credit payables filter includes fully and partially unpaid credit expenses', () => {
  const full = historicalClaim({body:{date:'2026-08-21',vendor:'Credit Full',amount:600,billPhoto:'/api/expenses/photo/c1.jpg',paymentType:'Credit'}});
  invoke('POST','/api/expenses/:id',{params:{id:full.body.expense.id},body:{ledger:'FOOD EXPENSE'},role:'owner'});
  invoke('POST','/api/expenses/:id/approve',{params:{id:full.body.expense.id},role:'owner'});
  const partial = historicalClaim({body:{date:'2026-08-21',vendor:'Credit Partial',amount:800,billPhoto:'/api/expenses/photo/c2.jpg',paymentType:'Credit'}});
  invoke('POST','/api/expenses/:id',{params:{id:partial.body.expense.id},body:{ledger:'FOOD EXPENSE'},role:'owner'});
  invoke('POST','/api/expenses/:id/approve',{params:{id:partial.body.expense.id},role:'owner'});
  invoke('POST','/api/expenses/:id/pay',{params:{id:partial.body.expense.id},body:{amount:200,account:'Counter Cash',paymentProof:'/api/expenses/photo/cpay.jpg'},role:'owner'});
  const credit = invoke('GET','/api/expenses/pending-payments',{query:{bucket:'credit',from:'2026-08-01',to:'2026-08-21'},role:'owner'});
  assert.equal(credit.status,200);
  assert.ok(credit.body.expenses.some(x=>x.id===full.body.expense.id&&x.balanceDue===600));
  assert.ok(credit.body.expenses.some(x=>x.id===partial.body.expense.id&&x.balanceDue===600));
});

test('Owner/Admin can edit finalized expenses with a mandatory audit reason', () => {
  const created=historicalClaim({body:{date:'2026-08-21',vendor:'Audit Vendor',amount:300,billPhoto:'/api/expenses/photo/audit.jpg',paymentType:'Cash'}});
  invoke('POST','/api/expenses/:id',{params:{id:created.body.expense.id},body:{ledger:'FOOD EXPENSE'},role:'owner'});
  invoke('POST','/api/expenses/:id/approve',{params:{id:created.body.expense.id},role:'owner'});
  const blocked=invoke('POST','/api/expenses/:id',{params:{id:created.body.expense.id},body:{vendor:'Corrected Audit Vendor'},role:'owner'});
  assert.equal(blocked.status,400);
  const edited=invoke('POST','/api/expenses/:id',{params:{id:created.body.expense.id},body:{vendor:'Corrected Audit Vendor',amount:450,requestedAmount:450,editReason:'Corrected vendor and amount'},role:'owner'});
  assert.equal(edited.status,200);
  assert.equal(edited.body.expense.vendor,'Corrected Audit Vendor');
  assert.equal(edited.body.expense.amount,450);
  assert.equal(edited.body.expense.requestedAmount,450);
  assert.equal(edited.body.expense.auditHistory.at(-1).reason,'Corrected vendor and amount');
  assert.ok(edited.body.expense.auditHistory.at(-1).changes.some(x=>x.field==='amount'&&x.before===300&&x.after===450));
  assert.equal(invoke('POST','/api/expenses/:id',{params:{id:created.body.expense.id},body:{vendor:'No Access',editReason:'test'},role:'accounting'}).status,403);
  invoke('POST','/api/expenses/:id/pay',{params:{id:created.body.expense.id},role:'owner',body:{amount:450,account:'Axis Bank 3448',paymentProof:'/api/expenses/photo/account-before.jpg'}});
  const accountFixed=invoke('POST','/api/expenses/:id',{params:{id:created.body.expense.id},role:'owner',body:{paymentAccount:'Prashant Axis 3645',editReason:'Correct paying account'}});
  assert.equal(accountFixed.status,200);assert.equal(accountFixed.body.expense.account,'Prashant Axis 3645');assert.equal(accountFixed.body.expense.payments.at(-1).account,'Prashant Axis 3645');
  const oldLedger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448'}}).body;
  const newLedger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Prashant Axis 3645'}}).body;
  assert.ok(!oldLedger.entries.some(x=>x.id===created.body.expense.id+'/PAY-001'));assert.ok(newLedger.entries.some(x=>x.id===created.body.expense.id+'/PAY-001'));
  const adminUnchanged=invoke('POST','/api/expenses/:id',{params:{id:created.body.expense.id},role:'admin',body:{paymentAccount:'Prashant Axis 3645',editReason:'Admin confirms unchanged paying account'}});
  assert.equal(adminUnchanged.status,200);assert.equal(adminUnchanged.body.expense.payments.at(-1).account,'Prashant Axis 3645');
});

test('Owner/Admin can correct an expense entity before payment and the change is audited', () => {
  const made=invoke('POST','/api/expenses',{body:{nature:'SANKI',vendor:'Entity Fix Vendor',amount:250,billPhoto:'/api/expenses/photo/entity.jpg',paymentType:'Cash'}});
  const id=made.body.expense.id;
  const moved=invoke('POST','/api/expenses/:id',{params:{id},role:'owner',body:{nature:'SAMAST'}});
  assert.equal(moved.body.expense.nature,'SAMAST');
  assert.ok(moved.body.expense.auditHistory.at(-1).changes.some(x=>x.field==='nature'&&x.before==='SANKI'&&x.after==='SAMAST'));
  const claimantBlocked=invoke('POST','/api/expenses/:id',{params:{id},role:'claimant',body:{nature:'SANKI'}});
  assert.equal(claimantBlocked.status,403);
});

test('account ledgers show newest entries first and Axis sales begin on 2026-08-21', () => {
  invoke('POST','/api/expenses/transfers',{role:'owner',body:{nature:'SANKI',fromAccount:'Counter Cash',toAccount:'Tiana 0425',amount:10,date:'2026-08-19',proof:'/api/expenses/photo/t-old.jpg'}});
  invoke('POST','/api/expenses/transfers',{role:'owner',body:{nature:'SANKI',fromAccount:'Counter Cash',toAccount:'Tiana 0425',amount:20,date:'2026-08-21',proof:'/api/expenses/photo/t-new.jpg'}});
  const cash=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Counter Cash'},role:'owner'}).body.entries.filter(x=>x.kind!=='opening');
  assert.ok(cash[0].date>=cash.at(-1).date);
  fs.writeFileSync(path.join(tempDir,'sales.json'),JSON.stringify({sales:[
    {id:'OLD-SALE',day:'2026-08-20',paymentMode:'UPI',total:100,channel:'POS'},
    {id:'NEW-SALE',day:'2026-08-21',paymentMode:'UPI',total:200,channel:'POS'}
  ]}));
  const axis=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Axis Bank 3448'},role:'owner'}).body.entries;
  assert.equal(axis.some(x=>x.id==='SALE/OLD-SALE'),false);
  assert.equal(axis.some(x=>x.id==='SALE/NEW-SALE'),true);
});

test('Counter Cash resets on 22 August and cash sales round upward to the next ₹10', () => {
  fs.writeFileSync(path.join(tempDir,'sales.json'),JSON.stringify({sales:[
    {id:'CASH-OLD',day:'2026-08-21',paymentMode:'Cash',total:999,channel:'POS'},
    {id:'CASH-1999',day:'2026-08-22',paymentMode:'Cash',total:1999,channel:'POS'},
    {id:'CASH-1496',day:'2026-08-22',paymentMode:'Cash',total:1496,channel:'POS'},
    {id:'CASH-9992',day:'2026-08-22',paymentMode:'Cash',total:9992,channel:'POS'},
    {id:'CASH-1749',day:'2026-08-22',paymentMode:'Cash',total:1749,channel:'POS'}
  ]}));
  const ledger=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Counter Cash'},role:'owner'}).body;
  assert.equal(ledger.entries.some(x=>x.id==='SALE/CASH-OLD'),false);
  assert.equal(ledger.entries.find(x=>x.id==='OPENING').credit,5240);
  assert.equal(ledger.entries.find(x=>x.id==='OPENING').date,'2026-08-22');
  assert.deepEqual(['CASH-1999','CASH-1496','CASH-9992','CASH-1749'].map(id=>ledger.entries.find(x=>x.id==='SALE/'+id).credit),[2000,1500,10000,1750]);
});

test('Shopify Paytm and non-cash POS sales enter clearing before payout, while other sales keep their route', () => {
  fs.writeFileSync(path.join(tempDir,'orders.json'),JSON.stringify({orders:{
    paytm:{id:'paytm',name:'#2718',orderNumber:2718,createdAt:'2026-08-23T10:00:00Z',financialStatus:'paid',paymentGateways:['Paytm'],total:50000,refundAmount:0,note:'Paytm transaction 123456'},
    paytmStoreCreditRefund:{id:'paytmStoreCreditRefund',name:'#2719',orderNumber:2719,createdAt:'2026-08-24T10:00:00Z',financialStatus:'paid',paymentGateways:['Paytm'],total:5000,refundAmount:2000,storeCreditIssued:2000,note:'Paytm transaction 654322'},
    direct:{id:'direct',name:'#2800',orderNumber:2800,createdAt:'2026-09-10T10:00:00Z',channel:'POS',financialStatus:'paid',paymentGateways:['Paytm'],total:12500,refundAmount:0},
    unlabeled:{id:'unlabeled',name:'#2801',orderNumber:2801,createdAt:'2026-09-10T11:00:00Z',channel:'Website',financialStatus:'paid',paymentGateways:['manual'],total:7000,refundAmount:0},
    codWebsite:{id:'codWebsite',name:'#2801-COD',orderNumber:28011,createdAt:'2026-09-10T11:30:00Z',channel:'Website',financialStatus:'paid',paymentGateways:['Cash on Delivery (COD)'],total:11000,refundAmount:0},
    pendingCodShipped:{id:'pendingCodShipped',name:'#2811',orderNumber:2811,createdAt:'2026-09-12T11:30:00Z',channel:'Website',financialStatus:'pending',paymentGateways:['Cash on Delivery (COD)'],total:12000,refundAmount:0,shipments:[{awb:'VEL2811',status:'in_transit'}],paymentTransactions:[{id:'cod-pending-2811',kind:'sale',status:'pending',gateway:'Cash on Delivery (COD)',amount:12000}]},
    partialCodShipped:{id:'partialCodShipped',name:'#2812',orderNumber:2812,createdAt:'2026-09-12T12:00:00Z',channel:'Website',financialStatus:'partially_paid',paymentGateways:['Paytm','Cash on Delivery (COD)'],total:10000,refundAmount:0,shipments:[{awb:'VEL2812',status:'in_transit'}],paymentTransactions:[{id:'paytm-2812',kind:'sale',status:'success',gateway:'Paytm',amount:2000},{id:'cod-pending-2812',kind:'sale',status:'pending',gateway:'Cash on Delivery (COD)',amount:8000}]},
    pendingCodUnshipped:{id:'pendingCodUnshipped',name:'#2813',orderNumber:2813,createdAt:'2026-09-12T12:30:00Z',channel:'Website',financialStatus:'pending',paymentGateways:['Cash on Delivery (COD)'],total:13000,refundAmount:0,paymentTransactions:[{id:'cod-pending-2813',kind:'sale',status:'pending',gateway:'Cash on Delivery (COD)',amount:13000}]},
    pendingCodRto:{id:'pendingCodRto',name:'#2814',orderNumber:2814,createdAt:'2026-09-12T13:00:00Z',channel:'Website',financialStatus:'pending',paymentGateways:['Cash on Delivery (COD)'],total:14000,refundAmount:0,shipments:[{awb:'VEL2814',status:'rto'}],paymentTransactions:[{id:'cod-pending-2814',kind:'sale',status:'pending',gateway:'Cash on Delivery (COD)',amount:14000}]},
    pendingCodCancelled:{id:'pendingCodCancelled',name:'#2815',orderNumber:2815,createdAt:'2026-09-12T13:30:00Z',cancelledAt:'2026-09-12T14:00:00Z',channel:'Website',financialStatus:'pending',paymentGateways:['Cash on Delivery (COD)'],total:15000,refundAmount:0,shipments:[{awb:'VEL2815',status:'in_transit'}],paymentTransactions:[{id:'cod-pending-2815',kind:'sale',status:'pending',gateway:'Cash on Delivery (COD)',amount:15000}]},
    manualPos:{id:'manualPos',name:'#2802',orderNumber:2802,createdAt:'2026-09-10T12:00:00Z',channel:'POS',financialStatus:'paid',paymentGateways:['manual'],total:8000,refundAmount:0},
    cashPos:{id:'cashPos',name:'#2803',orderNumber:2803,createdAt:'2026-09-10T12:30:00Z',channel:'POS',financialStatus:'paid',paymentGateways:['Cash'],total:6000,refundAmount:0},
    creditPos:{id:'creditPos',name:'#2804',orderNumber:2804,createdAt:'2026-09-10T13:00:00Z',channel:'POS',financialStatus:'paid',paymentGateways:['Shopify Store Credit'],total:5000,refundAmount:0},
    mixedNoPaytm:{id:'mixedNoPaytm',name:'#2805',orderNumber:2805,createdAt:'2026-09-10T13:30:00Z',channel:'POS',financialStatus:'paid',paymentGateways:['Cash','Shopify Store Credit'],total:9000,refundAmount:0},
    notePending:{id:'notePending',name:'#2806',orderNumber:2806,createdAt:'2026-09-11T13:30:00Z',channel:'POS',financialStatus:'paid',paymentGateways:['manual'],note:'Paytm 654321',total:9100,refundAmount:0},
    cashWithNote:{id:'cashWithNote',name:'#2807',orderNumber:2807,createdAt:'2026-09-11T14:30:00Z',channel:'POS',financialStatus:'paid',paymentGateways:['Cash'],note:'reference 777777',total:9200,refundAmount:0},
    splitCashPaytm:{id:'splitCashPaytm',name:'#2808',orderNumber:2808,createdAt:'2026-09-11T15:30:00Z',channel:'POS',financialStatus:'paid',paymentGateways:['Cash','Paytm'],total:10000,refundAmount:0},
    multiRefund:{id:'multiRefund',name:'#2809',orderNumber:2809,createdAt:'2026-09-11T16:00:00Z',channel:'POS',financialStatus:'partially_refunded',paymentGateways:['Cash','Paytm UPI','Shopify Store Credit'],total:11000,refundAmount:1700,moneyRefunded:1500,storeCreditIssued:200,paymentTransactions:[{id:'cash-sale',kind:'sale',status:'success',gateway:'Cash',amount:5000},{id:'upi-sale',kind:'sale',status:'success',gateway:'Paytm UPI',amount:3000},{id:'card-sale',kind:'sale',status:'success',gateway:'Card',amount:2000},{id:'credit-sale',kind:'sale',status:'success',gateway:'Shopify Store Credit',amount:1000},{id:'cash-refund',parentId:'cash-sale',kind:'refund',status:'success',gateway:'Cash',amount:1000},{id:'upi-refund',parentId:'upi-sale',kind:'refund',status:'success',gateway:'Paytm UPI',amount:500},{id:'credit-refund',parentId:'credit-sale',kind:'refund',status:'success',gateway:'Shopify Store Credit',amount:200}],refundTransactions:[]},
    fullyRefundedCash:{id:'fullyRefundedCash',name:'#2810',orderNumber:2810,createdAt:'2026-09-11T16:30:00Z',channel:'POS',financialStatus:'refunded',paymentGateways:['Cash'],total:2000,refundAmount:2000,moneyRefunded:2000,paymentTransactions:[{id:'full-cash-sale',kind:'sale',status:'success',gateway:'Cash',amount:2000},{id:'full-cash-refund',parentId:'full-cash-sale',kind:'refund',status:'success',gateway:'Cash',amount:2000}],refundTransactions:[]},
    partiallyPaidCash:{id:'partiallyPaidCash',name:'#2801-PARTIAL',orderNumber:2801,createdAt:'2026-09-14T13:44:00Z',channel:'POS',financialStatus:'partially_paid',paymentGateways:['Cash'],total:12296,refundAmount:0,paymentTransactions:[{id:'partial-cash-sale',kind:'sale',status:'success',gateway:'Cash',amount:1100,manualPaymentGateway:true}],refundTransactions:[]},
    staffCollectedCod:{id:'staffCollectedCod',name:'#2726',orderNumber:2726,createdAt:'2026-08-24T15:10:00Z',channel:'Website',financialStatus:'paid',paymentGateways:['Cash on Delivery (COD)'],total:10494,refundAmount:0,paymentTransactions:[{id:'staff-cod-sale',kind:'sale',status:'success',gateway:'Cash on Delivery (COD)',amount:10494,manualPaymentGateway:true,message:'Manually marked as paid'}],refundTransactions:[]},
    beforeStart:{id:'beforeStart',name:'#2700',orderNumber:2700,createdAt:'2026-08-21T12:00:00Z',channel:'POS',financialStatus:'paid',paymentGateways:['manual'],total:9000,refundAmount:0},
    afterToday:{id:'afterToday',name:'#9990',orderNumber:9990,createdAt:'2099-09-20T12:00:00Z',channel:'POS',financialStatus:'paid',paymentGateways:['manual'],total:10000,refundAmount:0},
    credit:{id:'credit',name:'#2717',orderNumber:2717,createdAt:'2026-08-23T10:00:00Z',financialStatus:'paid',paymentGateways:['store credit'],total:20000,refundAmount:0},
    test:{id:'test',name:'#2720',orderNumber:2720,createdAt:'2026-08-23T10:00:00Z',financialStatus:'paid',paymentGateways:['Paytm'],total:100,refundAmount:0}
  }}));
  const expenseFile=path.join(tempDir,'expenses.json'),originalExpenseStore=fs.readFileSync(expenseFile,'utf8'),expenseStore=JSON.parse(originalExpenseStore);expenseStore.paytmShopifyPayments=expenseStore.paytmShopifyPayments||{};expenseStore.paytmShopifyPayments.splitCashPaytm={cashAmount:4000,paytmAmount:6000,storeCreditAmount:0,otherAmount:0,transactions:[{id:'cash-part',kind:'sale',gateway:'Cash',amount:4000},{id:'paytm-part',kind:'sale',gateway:'Paytm',amount:6000}]};fs.writeFileSync(expenseFile,JSON.stringify(expenseStore));
  const axis=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Axis Bank 3448'},role:'owner'}).body.entries;
  const clearing=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Paytm Settlement Clearing'},role:'owner'}).body.entries;
  const cashLedger=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Counter Cash'},role:'owner'}).body.entries;
  const websiteLedger=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Tiana Traders IndusInd 0437'},role:'owner'}).body.entries;
  const gokwikLedger=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'GoKwik Settlement Clearing'},role:'owner'}).body.entries;
  const velocityLedger=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Velocity'},role:'owner'}).body.entries;
  assert.equal(axis.some(x=>x.id==='SHOPIFY/paytm'),false);
  assert.equal(axis.some(x=>x.id==='SHOPIFY/direct'||x.id==='SHOPIFY/manualPos'),false);
  assert.equal(axis.some(x=>x.id==='SHOPIFY/unlabeled'),false);
  assert.equal(axis.find(x=>x.id==='SHOPIFY/afterToday').credit,10000);
  const receipt=clearing.find(x=>x.id==='PAYTM-RECEIPTS/2026-08-23');assert.equal(receipt.credit,0);assert.deepEqual(receipt.connectedSales.map(x=>x.id),['SHOPIFY/paytm']);
  const paytmSale=clearing.find(x=>x.id==='PAYTM-SALE/SHOPIFY/paytm');assert.equal(paytmSale.credit,50000);assert.equal(paytmSale.noteSuffixes[0],'123456');
  const refundedToCredit=clearing.find(x=>x.id==='PAYTM-SALE/SHOPIFY/paytmStoreCreditRefund');assert.equal(refundedToCredit.credit,5000,'store credit issued later does not reduce the original Paytm receipt');
  const september=clearing.find(x=>x.id==='PAYTM-RECEIPTS/2026-09-10');assert.equal(september.credit,0);assert.deepEqual(september.connectedSales.map(x=>x.id),['SHOPIFY/direct']);assert.equal(clearing.find(x=>x.id==='PAYTM-SALE/SHOPIFY/direct').credit,12500);
  assert.equal(clearing.some(x=>(x.connectedSales||[]).some(y=>['SHOPIFY/beforeStart','SHOPIFY/afterToday'].includes(y.id))),false);
  assert.equal(clearing.some(x=>['SHOPIFY/credit','SHOPIFY/test'].includes(x.id)),false);
  assert.equal(clearing.some(x=>['cashPos','creditPos','mixedNoPaytm','manualPos'].includes(String(x.orderId))),false,'cash, store-credit and unverified POS orders never enter Paytm Clearing');
  const pending=clearing.find(x=>x.id==='PAYTM-PENDING/notePending');assert.equal(pending.credit,0);assert.equal(pending.orderTotal,9100);assert.deepEqual(pending.noteSuffixes,['654321']);
  assert.equal(clearing.some(x=>x.id==='PAYTM-PENDING/cashWithNote'),false,'an explicit cash sale is not treated as Paytm from a free-form number alone');
  assert.equal(cashLedger.find(x=>x.id==='SHOPIFY/cashPos').credit,6000,'a pure Shopify cash order credits Counter Cash');
  assert.equal(cashLedger.find(x=>x.id==='SHOPIFY/cashWithNote').credit,9200,'a cash order remains cash even when its note contains digits');
  assert.equal(cashLedger.find(x=>x.id==='SHOPIFY/splitCashPaytm').credit,4000,'the verified cash component of a split sale credits Counter Cash');
  assert.equal(clearing.find(x=>x.id==='PAYTM-SALE/SHOPIFY/splitCashPaytm/NONCASH').credit,6000,'the verified Paytm component remains in clearing');
  assert.equal(cashLedger.find(x=>x.id==='SHOPIFY/multiRefund').credit,4000,'cash is reduced only by its own successful refund component');
  assert.equal(clearing.find(x=>x.id==='PAYTM-SALE/SHOPIFY/multiRefund/NONCASH').credit,2500,'Paytm UPI is reduced only by its own refund component');
  assert.equal(clearing.find(x=>x.id==='PAYTM-SALE/SHOPIFY/multiRefund/PAYMENT-1').credit,2000,'a third successful payment method remains a separate component');
  assert.equal(cashLedger.some(x=>x.orderId==='fullyRefundedCash'),false,'a fully refunded cash component leaves no Cash Counter receipt');
  assert.equal(cashLedger.find(x=>x.orderId==='partiallyPaidCash').credit,1100,'a partially paid order posts only the successful cash payment, not its unpaid balance');
  assert.equal(cashLedger.find(x=>x.orderId==='staffCollectedCod').credit,10494,'website COD manually collected by staff posts to Counter Cash');
  assert.equal(velocityLedger.some(x=>x.orderId==='staffCollectedCod'),false,'staff-collected COD is not a Velocity receivable');
  assert.equal(websiteLedger.some(x=>x.id==='SHOPIFY/unlabeled'),false,'website receipts must not directly credit IndusInd 0437');
  assert.equal(gokwikLedger.find(x=>x.id==='SHOPIFY/unlabeled').credit,7000,'website receipts enter GoKwik clearing before the net settlement');
  assert.equal(velocityLedger.find(x=>x.id==='SHOPIFY/codWebsite').credit,11000,'COD sales accrue in Velocity instead of Counter Cash or a bank account');
  assert.equal(cashLedger.some(x=>x.id==='SHOPIFY/codWebsite'),false,'Cash on Delivery is not counter cash');
  assert.equal(velocityLedger.find(x=>x.id==='SHOPIFY/pendingCodShipped/PAYMENT-1').credit,12000,'a shipped pending COD order enters Velocity before settlement');
  assert.equal(velocityLedger.find(x=>x.id==='SHOPIFY/partialCodShipped/PAYMENT-1').credit,8000,'only the unpaid COD remainder enters Velocity for a partial-COD order');
  assert.equal(clearing.find(x=>x.id==='PAYTM-SALE/SHOPIFY/partialCodShipped/NONCASH').credit,2000,'the received Paytm component remains in Paytm clearing');
  assert.equal(velocityLedger.some(x=>x.orderId==='pendingCodUnshipped'),false,'an unshipped COD order is not yet a Velocity receivable');
  assert.equal(velocityLedger.some(x=>x.orderId==='pendingCodRto'),false,'an RTO shipment is excluded from the Velocity receivable');
  assert.equal(velocityLedger.some(x=>x.orderId==='pendingCodCancelled'),false,'a cancelled order is excluded from the Velocity receivable');
  assert.equal(velocityLedger.filter(x=>x.orderId==='codWebsite').length,1,'an existing paid COD sale is not duplicated by pending COD recognition');
  const secondVelocity=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Velocity'},role:'owner'}).body.entries;
  assert.deepEqual(secondVelocity.filter(x=>x.orderId==='pendingCodShipped'),velocityLedger.filter(x=>x.orderId==='pendingCodShipped'),'reloading the Velocity ledger does not create a second pending receivable');
  const manualCodAllocation=JSON.parse(fs.readFileSync(expenseFile,'utf8'));manualCodAllocation.saleAllocationOverrides=manualCodAllocation.saleAllocationOverrides||{};manualCodAllocation.saleAllocationOverrides['SHOPIFY/pendingCodShipped']={cashAmount:2500,nonCashAccount:'Velocity',reason:'Verified staff-collected part retained'};fs.writeFileSync(expenseFile,JSON.stringify(manualCodAllocation));
  const allocatedCash=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Counter Cash'},role:'owner'}).body.entries,allocatedVelocity=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Velocity'},role:'owner'}).body.entries;
  assert.equal(allocatedCash.find(x=>x.id==='SHOPIFY/pendingCodShipped').credit,2500,'pending COD does not override the approved cash allocation');
  assert.equal(allocatedVelocity.find(x=>x.id==='SHOPIFY/pendingCodShipped/NONCASH').credit,9500,'the approved non-cash allocation remains authoritative');
  assert.equal(allocatedVelocity.some(x=>x.id==='SHOPIFY/pendingCodShipped/PAYMENT-1'),false,'the pending COD fallback cannot add a second receivable beside an explicit allocation');
  fs.writeFileSync(expenseFile,JSON.stringify(expenseStore));
  const config=invoke('GET','/api/expenses/config',{role:'owner'}).body;
  assert.equal(config.ledgerAccountsByNature.SANKI.includes('Paytm Settlement Clearing'),true);
  assert.equal(config.bankAccountsByNature.SANKI.includes('Paytm Settlement Clearing'),false,'virtual Paytm clearing is not a bank-statement account');
  assert.equal(config.reconciliationAccountsByNature.SANKI.includes('Paytm Settlement Clearing'),true,'the universal reconciliation workflow also covers clearing ledgers');
  assert.equal(config.accountsByNature.SANKI.includes('Paytm Settlement Clearing'),false);
  assert.equal(invoke('GET','/api/expenses/bank-statements',{role:'owner',query:{nature:'SANKI',account:'Paytm Settlement Clearing'}}).status,200);
  assert.equal(fs.readFileSync(path.join(tempDir,'orders.json'),'utf8').includes('store credit'),true);
  const before=fs.readFileSync(expenseFile,'utf8'),stored=JSON.parse(before);
  stored.bankDateOverrides=stored.bankDateOverrides||{};stored.bankDateOverrides['SHOPIFY/direct']={bankDate:'2026-09-10',bankTransactionId:'BTX-ALREADY-LINKED'};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const protectedAxis=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Axis Bank 3448'},role:'owner'}).body.entries;
  assert.equal(protectedAxis.find(x=>x.id==='SHOPIFY/direct').credit,12500,'a bank-linked sale is not silently moved');
  fs.writeFileSync(expenseFile,originalExpenseStore);
});

test('ICICI savings statement ignores only balance-neutral UPI reversal display rows',()=>{
  const text=`Statement of Transactions in Saving Account no. XXXXXXXX0992 for the period September 1, 2026 - September 28, 2026
Withdrawal
Amount (INR)
Deposit
Amount (INR)
Balance
10306.09.2026
CUSTOMER
UPI/CUSTOMER/7054165648@pty/UPI/BANK/661526913611/ICIabc
660.0010203.51
10406.09.2026
RVSLLUVKUS
UPI/RVSLLUVKUS/7982361268@axl/UPI/Kotak/661570700247/ICIdef
300.0010203.51
10506.09.2026
LUVKUSH
UPI/LUVKUSH/7982361268@axl/UPI/Kotak/661570700247/ICIdef
300.009903.51
10606.09.2026
LUVKUSH
UPI/LUVKUSH/7982361268@axl/UPI/Kotak/661596115981/ICIghi
300.009903.51
10706.09.2026
RVSLLUVKUS
UPI/RVSLLUVKUS/7982361268@axl/UPI/Kotak/661596115981/ICIghi
300.0010203.51`;
  const rows=parseBankStatementText(text);
  assert.deepEqual(rows.map(x=>[x.row,x.debit,x.credit,x.balance]),[[103,660,0,10203.51],[105,300,0,9903.51],[107,0,300,10203.51]]);
  assert.equal(rows.statementSummary.accountLast4,'0992');assert.equal(rows.statementSummary.validated,true);
});

test('ICICI transaction-history PDF accepts the current Account heading',()=>{
  const text=`Statement of Transactions in Account no. XXXXXXXX0992 for the period November 1, 2026 - November 2, 2026
Withdrawal
Amount (INR)
Deposit
Amount (INR)
Balance
10101.11.2026
MERCHANT
UPI/MERCHANT/store@upi/Payment fr/BANK/123456789001/ICIabc
100.00900.00
10202.11.2026
CUSTOMER
UPI/CUSTOMER/customer@upi/Payment fr/BANK/123456789002/ICIdef
200.001100.00`;
  const rows=parseBankStatementText(text);
  assert.deepEqual(rows.map(x=>[x.row,x.date,x.debit,x.credit,x.balance]),[
    [101,'2026-11-01',100,0,900],
    [102,'2026-11-02',0,200,1100]
  ]);
  assert.deepEqual(rows.statementSummary,{
    format:'ICICI Bank PDF',accountLast4:'0992',from:'2026-11-01',to:'2026-11-02',openingBalance:1000,closingBalance:1100,totalDebits:100,totalCredits:200,validated:true
  });
});

test('bank-charge reconciliation adjustments become visible spending without double-posting the bank', () => {
  invoke('POST','/api/expenses/balances',{role:'owner',body:{nature:'SANKI',adjust:{account:'Axis Bank 3448',direction:'deduct',amount:250,date:'2026-08-22',note:'Bank charges'}}});
  invoke('POST','/api/expenses/balances',{role:'owner',body:{nature:'SANKI',adjust:{account:'Axis Bank 3448',direction:'deduct',amount:45,date:'2026-08-22',note:'Bank charges'}}});
  const spending=invoke('GET','/api/expenses/spending-dashboard',{role:'owner',query:{from:'2026-08-22',to:'2026-08-22',nature:'SANKI',category:'BANK CHARGES'}}).body;
  const repaired=spending.payments.filter(x=>x.kind==='Bank-reconciled expense'&&x.account==='Axis Bank 3448');
  assert.equal(repaired.reduce((n,x)=>n+x.amount,0),295);
  assert.deepEqual(repaired.map(x=>x.amount).sort((a,b)=>a-b),[45,250]);
  const expenseStorePath=path.join(tempDir,'expenses.json'),store=JSON.parse(fs.readFileSync(expenseStorePath,'utf8'));
  store.paytmSettlements.push({id:'PTM-LEGACY-NOTE',date:'2026-08-22',bankAccount:'Axis Bank 3448',netAmount:14755.36,grossAmount:14755.36,chargeAmount:0,orderIds:['2718','2721'],reason:'Paytm settlement; charges ₹539.64'});
  fs.writeFileSync(expenseStorePath,JSON.stringify(store));
  const repairedPaytm=invoke('GET','/api/expenses/spending-dashboard',{role:'owner',query:{from:'2026-08-22',to:'2026-08-22',nature:'SANKI',category:'PAYTM CHARGES'}}).body.payments.find(x=>x.vendor==='Paytm');
  assert.equal(repairedPaytm.amount,540);
  const persisted=JSON.parse(fs.readFileSync(expenseStorePath,'utf8')).paytmSettlements.find(x=>x.id==='PTM-LEGACY-NOTE');
  assert.equal(persisted.chargeAmount,539.64);
  assert.equal(persisted.grossAmount,15295);
  assert.equal(JSON.parse(fs.readFileSync(expenseStorePath,'utf8')).reconciliationExpenses.find(x=>x.settlementId==='PTM-LEGACY-NOTE').category,'PAYTM CHARGES');
  const classifiedStore=JSON.parse(fs.readFileSync(expenseStorePath,'utf8')),classifiedPaytm=classifiedStore.reconciliationExpenses.find(x=>x.settlementId==='PTM-LEGACY-NOTE');
  classifiedPaytm.category='Fittings';classifiedPaytm.classificationRevision=1;classifiedPaytm.auditHistory=[{classificationOnly:true,reason:'Owner reporting correction'}];
  fs.writeFileSync(expenseStorePath,JSON.stringify(classifiedStore));
  invoke('GET','/api/expenses/spending-dashboard',{role:'owner',query:{from:'2026-08-22',to:'2026-08-22',nature:'SANKI',category:'Fittings'}});
  const preservedPaytm=JSON.parse(fs.readFileSync(expenseStorePath,'utf8')).reconciliationExpenses.find(x=>x.settlementId==='PTM-LEGACY-NOTE');
  assert.equal(preservedPaytm.category,'Fittings','legacy Paytm repair preserves an audited Review Classification correction');
  assert.equal(preservedPaytm.classificationRevision,1);
  const source=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(source,/Connected sales:/);
  assert.match(source,/Hidden \/ unknown charges/);
});

test('review classification corrections flow into finalized bank-expense vendor ledgers', () => {
  const expenseStorePath=path.join(tempDir,'expenses.json'),baseline=fs.existsSync(expenseStorePath)?fs.readFileSync(expenseStorePath,'utf8'):'{}';
  try{
    const stored=JSON.parse(baseline),id='BRE-VENDOR-CLASSIFICATION',amount=1499;
    stored.reconciliationExpenses=stored.reconciliationExpenses||[];
    stored.reconciliationExpenses=stored.reconciliationExpenses.filter(row=>row.id!==id);
    const row={id,nature:'SANKI',date:'2097-03-01',category:'Fittings',vendor:'Old Bank Vendor',particulars:'Bank-created historical expense',amount,account:'Axis Bank 3448',paymentType:'Bank reconciliation',bankTransactionId:'BTX-VENDOR-CLASSIFICATION',createdBy:'owner-user',createdAt:'2097-03-01T10:00:00.000Z'};
    stored.reconciliationExpenses.push(row);
    fs.writeFileSync(expenseStorePath,JSON.stringify(stored));
    const corrected=invoke('PATCH','/api/expenses/classification-review/:id',{role:'owner',params:{id},body:{sourceType:'reconciliation_expense',expectedRevision:0,fingerprint:classificationReview.recordFingerprint(row,'reconciliation_expense'),vendor:'Corrected Bank Vendor',reason:'Correct historical bank-created vendor'}});
    assert.equal(corrected.status,200,JSON.stringify(corrected.body));
    const response=invoke('GET','/api/expenses/vendors',{role:'owner',query:{nature:'SANKI',search:'Corrected Bank Vendor',from:'2097-03-01',to:'2097-03-01'}});
    assert.equal(response.status,200,JSON.stringify(response.body));
    const book=response.body.vendors.find(vendor=>vendor.name==='Corrected Bank Vendor');
    assert.ok(book,'the corrected vendor gets a vendor book');
    assert.equal(book.billed,amount);assert.equal(book.paid,amount);assert.equal(book.outstanding,0);
    assert.equal(book.entries.filter(entry=>entry.id===id).length,1,'the finalized bank expense is counted once');
    const expenseLine=book.ledgerRows.find(entry=>entry.entryId===id&&entry.kind==='expense');
    const paymentLine=book.ledgerRows.find(entry=>entry.entryId===id&&entry.kind==='payment');
    assert.equal(expenseLine.out,amount);assert.equal(paymentLine.in,amount);
    assert.equal(paymentLine.reference,'BTX-VENDOR-CLASSIFICATION');
  }finally{fs.writeFileSync(expenseStorePath,baseline);}
});

test('Paytm clearing starts on 22 August and shows settlement and charges separately',()=>{
  const expenseStorePath=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseStorePath,'utf8')),baseline=JSON.parse(JSON.stringify(stored));
  stored.receipts.push({id:'RCPT-PRE-PAYTM',nature:'SANKI',account:'Paytm Settlement Clearing',receiptType:'other',source:'Pre-start Paytm activity',amount:100,date:'2026-08-21'});
  fs.writeFileSync(path.join(tempDir,'orders.json'),JSON.stringify({orders:{sale:{id:'sale-15295',name:'#SALE15295',orderNumber:'SALE15295',createdAt:'2026-08-21T10:00:00Z',financialStatus:'paid',paymentGateways:['Paytm'],total:15295,refundAmount:0}}}));
  stored.paytmSettlements=[{id:'PTM-DISPLAY',date:'2026-08-22',bankAccount:'Axis Bank 3448',bankTransactionId:'BTX-PAYTM-DISPLAY',netAmount:14755.36,grossAmount:15295,chargeAmount:539.64,orderIds:['SALE15295'],reason:'Daily Paytm settlement'}];stored.bankStatements=stored.bankStatements||{};stored.bankStatements['Axis Bank 3448']={transactions:{paytm:{id:'BTX-PAYTM-DISPLAY',date:'2026-08-22',credit:14755.36,debit:0,reference:'PAYTM-REF-22'}},imports:[]};fs.writeFileSync(expenseStorePath,JSON.stringify(stored));
  const entries=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Paytm Settlement Clearing',from:'2026-08-21',to:'2026-08-22'}}).body.entries,receipt=entries.find(x=>x.kind==='paytm_customer_receipts'),sale=entries.find(x=>x.id==='PAYTM-SALE/SHOPIFY/sale-15295'),settlement=entries.find(x=>x.kind==='paytm_settlement'),charge=entries.find(x=>x.kind==='paytm_charge');
  const axisEntries=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448',from:'2026-08-21',to:'2026-08-22'}}).body.entries,axisSettlement=axisEntries.find(x=>x.id==='PTM-DISPLAY');
  assert.equal(receipt,undefined);assert.equal(sale,undefined);assert.equal(entries.some(x=>x.kind!=='opening'&&x.date<'2026-08-22'),false);assert.equal(entries.find(x=>x.kind==='opening').balance,14755.36);
  assert.equal(settlement.date,'2026-08-22');assert.equal(settlement.debit,14755.36);assert.equal(settlement.reference,'PAYTM-REF-22');assert.equal(charge.debit,539.64);assert.equal(charge.reference,'PAYTM-REF-22');assert.equal(charge.balance,-539.64);
  assert.equal(axisSettlement.credit,14755.36);assert.equal(axisSettlement.reference,'PAYTM-REF-22');assert.equal(axisSettlement.description,'Paytm settlement from Paytm Settlement Clearing');
  fs.writeFileSync(path.join(tempDir,'orders.json'),JSON.stringify({orders:{}}));
  const legacyEntries=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Paytm Settlement Clearing',from:'2026-08-21',to:'2026-08-22'}}).body.entries,legacyReceipt=legacyEntries.find(x=>x.kind==='paytm_customer_receipts');
  assert.equal(legacyReceipt,undefined);assert.equal(legacyEntries.some(x=>x.kind!=='opening'&&x.date<'2026-08-22'),false);
  const paytmUi=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(paytmUi,/detailedStatementCard\.insertAdjacentHTML\('beforebegin','<div id="paytmReconciliationWorkspace"/,'the Paytm reconciliation workspace is placed above the detailed statement');
  assert.doesNotMatch(paytmUi,/paytmWorkspace\.parentNode\.appendChild\(paytmWorkspace\)/,'the old below-ledger Paytm workspace placement is removed');
  fs.writeFileSync(expenseStorePath,JSON.stringify(baseline));
});

test('a dated Paytm opening is authoritative and does not add hidden pre-start activity',()=>{
  const expenseStorePath=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseStorePath,'utf8')),baseline=JSON.parse(JSON.stringify(stored));
  const saved=invoke('POST','/api/expenses/balances',{role:'owner',query:{},body:{nature:'SANKI',setOpening:{account:'Paytm Settlement Clearing',amount:14755.36,effectiveDate:'2026-08-22',reason:'Owner-confirmed opening'}}});assert.equal(saved.status,200,JSON.stringify(saved.body));
  const savedStore=JSON.parse(fs.readFileSync(expenseStorePath,'utf8'));stored.openingBalances=savedStore.openingBalances;stored.openingBalanceDates=savedStore.openingBalanceDates;stored.auditLog=savedStore.auditLog;
  stored.receipts.push({id:'RCPT-PRE-PAYTM-OPENING',nature:'SANKI',account:'Paytm Settlement Clearing',receiptType:'other',source:'Already included history',amount:100,date:'2026-08-21'});
  stored.paytmSettlements=[{id:'PTM-AUTHORITATIVE-OPENING',date:'2026-08-22',bankAccount:'Axis Bank 3448',netAmount:14755.36,grossAmount:14755.36,chargeAmount:0,orderIds:[]}];fs.writeFileSync(expenseStorePath,JSON.stringify(stored));
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Paytm Settlement Clearing',from:'2026-08-21',to:'2026-08-22'}}).body;
  assert.equal(ledger.entries.find(x=>x.kind==='opening').balance,14755.36);assert.equal(ledger.entries.find(x=>x.kind==='paytm_settlement').balance,0);assert.equal(ledger.balance,0);
  const tile=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI',to:'2026-08-22'}}).body.accounts.find(x=>x.name==='Paytm Settlement Clearing');assert.equal(tile.balance,0);
  fs.writeFileSync(expenseStorePath,JSON.stringify(baseline));
});

test('Telegram approval and payment keep one expense isolated through its complete lifecycle', () => {
  const created=invoke('POST','/api/expenses',{body:{nature:'SANKI',vendor:'Telegram Vendor',particulars:'Telegram fuel',amount:225,bill:'printed',billPhoto:'/api/expenses/photo/tg-bill.jpg',qrPhoto:'/api/expenses/photo/tg-qr.jpg',paymentType:'UPI'}});
  const id=created.body.expense.id;
  const approved=telegramApproveExpense(id,'prashant',{ledger:'Fuel Expenses',amount:225});
  assert.equal(approved.success,true);
  assert.equal(approved.expense.status,'approved');
  assert.equal(approved.expense.approvedBy,'prashant');
  assert.equal(approved.expense.ledger,'Fuel Expenses');
  const paid=telegramRecordPayment(id,'prashant',{amount:225,account:'3645',date:'2026-08-24',proof:'/api/expenses/photo/tg-payment.jpg'});
  assert.equal(paid.success,true);
  assert.equal(paid.expense.status,'paid');
  assert.equal(paid.payment.account,'Prashant Axis 3645');
  const final=telegramExpense(id);
  assert.equal(final.payments.length,1);
  const stored=JSON.parse(fs.readFileSync(path.join(tempDir,'expenses.json'),'utf8'));
  const lifecycle=(stored.auditLog||[]).filter(x=>x.subjectId===id);
  assert.ok(lifecycle.some(x=>x.action==='APPROVED'&&x.device==='Telegram'));
  assert.ok(lifecycle.some(x=>x.action==='PAYMENT_RECORDED'&&x.device==='Telegram'));
  const telegramSource=fs.readFileSync(path.join(__dirname,'..','modules','telegram.js'),'utf8');
  assert.match(telegramSource,/callback_data:'ba:approve:'\+id/);
  assert.match(telegramSource,/callback_data:'bp:start:'\+e\.id/);
  assert.match(telegramSource,/msg\.reply_to_message&&msg\.reply_to_message\.message_id/);
  assert.match(telegramSource,/notifyExpenseForApproval/);
  assert.match(telegramSource,/is already fully paid\. No second payment can be recorded/);
  assert.match(telegramSource,/is already fully paid\. This screenshot was not recorded/);
  assert.match(telegramSource,/function notifyUserWithPhoto/);
  assert.match(telegramSource,/callback_data:'am:transfer'/);
  assert.match(telegramSource,/callback_data:'am:received'/);
  assert.match(telegramSource,/callback_data:'am:pay'/);
  assert.match(telegramSource,/callback_data:'am:reimburse'/);
  assert.match(telegramSource,/callback_data:'am:more'/);
  assert.match(telegramSource,/Only the Owner or Admin can operate the Accounts menu/);
  assert.match(telegramSource,/Account adjustment/);
  assert.match(telegramSource,/Receivable collection/);
  assert.match(telegramSource,/Partial vendor payment/);
  assert.match(telegramSource,/Consolidated bill payment/);
  assert.match(telegramSource,/Procurement payable/);
  assert.match(telegramSource,/TELEGRAM_PERSONAL_BOT_TOKEN/);
  assert.match(telegramSource,/personal-webhook/);
  assert.match(telegramSource,/handlePersonalMessage/);
  assert.match(telegramSource,/handlePersonalCallback/);
  assert.match(telegramSource,/function sendPersonalApprovalPreview/);
  assert.match(telegramSource,/action==='categories'\|\|action==='catpage'/);
  assert.match(telegramSource,/return sendPersonalApprovalPreview\(id,draft\)/);
  assert.match(telegramSource,/Already paid by claimant/);
  assert.match(telegramSource,/Not paid yet/);
  assert.match(telegramSource,/function approvalCategorySuggestions/);
  assert.match(telegramSource,/Search category/);
  assert.match(telegramSource,/Closest existing categories/);
  assert.match(telegramSource,/PERSONAL screenshots now belong in/);
  assert.match(telegramSource,/Only an authorised PERSONAL user can use this bot/);
  const expenseSource=fs.readFileSync(path.join(__dirname,'..','modules','expenses.js'),'utf8');
  assert.match(expenseSource,/Payment proof is attached below/);
  assert.match(expenseSource,/Amount paid:/);
  assert.match(expenseSource,/telegram\.notifyUserWithPhoto\(username,proof,details,button\)/);
  const duplicate=telegramRecordPayment(id,'prashant',{amount:225,account:'3645',date:'2026-08-24',proof:'/api/expenses/photo/tg-payment-duplicate.jpg'});
  assert.equal(duplicate.success,false);
  assert.match(duplicate.error,/not awaiting a vendor payment/);
  assert.equal(telegramExpense(id).payments.length,1);
});

test('Telegram can record a one-tap-account provisional payment without approving or double-posting the expense',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.readFileSync(file);
  try{
    const created=invoke('POST','/api/expenses',{body:{nature:'SANKI',vendor:'Pending Telegram Vendor',particulars:'Pending repair bill',amount:418,bill:'printed',billPhoto:'/api/expenses/photo/pending-bill.jpg',qrPhoto:'/api/expenses/photo/pending-qr.jpg',paymentType:'UPI'}}),id=created.body.expense.id;
    const prashantAccounts=telegramPayingAccounts('SANKI','prashant',['admin']);
    assert.ok(prashantAccounts.includes('Prashant Axis 3645'));assert.ok(prashantAccounts.includes('Counter Cash'));assert.ok(prashantAccounts.includes('Gagan Sir Cash'));assert.equal(prashantAccounts.includes('Axis Bank 3448'),false);
    const provisional=telegramRecordProvisionalPayment(id,'prashant',{amount:418,account:'Prashant Axis 3645',date:'2026-10-16',proof:'/api/expenses/photo/provisional-payment.jpg',sourceKey:'telegram-payment:test:provisional-1'},{roles:['admin']});
    assert.equal(provisional.success,true);assert.equal(provisional.expense.status,'pending');assert.equal(provisional.expense.approvedAt,null);assert.equal(provisional.expense.paidAmount,0);assert.equal(provisional.expense.provisionalPaidAmount,418);assert.equal(provisional.payment.provisional,true);
    const ledgerBefore=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Prashant Axis 3645',from:'2026-10-16',to:'2026-10-16'}}).body.entries,entryBefore=ledgerBefore.find(x=>x.id===id+'/'+provisional.payment.id);
    assert.equal(entryBefore.kind,'provisional_expense_payment');assert.equal(entryBefore.debit,418);assert.equal(entryBefore.approvalPending,true);
    const approved=telegramApproveExpense(id,'prashant',{ledger:'REPAIR & MAINTANCE'});
    assert.equal(approved.success,true);assert.equal(approved.expense.status,'paid');assert.equal(approved.expense.paidAmount,418);assert.equal(approved.expense.payments.length,1);assert.equal(approved.expense.payments[0].id,provisional.payment.id);assert.equal(approved.expense.payments[0].provisional,undefined);
    const ledgerAfter=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Prashant Axis 3645',from:'2026-10-16',to:'2026-10-16'}}).body.entries.filter(x=>x.id===id+'/'+provisional.payment.id);
    assert.equal(ledgerAfter.length,1,'approval must promote the same movement instead of posting a second debit');assert.equal(ledgerAfter[0].kind,'expense');
    const stored=JSON.parse(fs.readFileSync(file)),events=(stored.auditLog||[]).filter(x=>x.subjectId===id);assert.ok(events.some(x=>x.action==='PROVISIONAL_PAYMENT_RECORDED'));assert.ok(events.some(x=>x.action==='PROVISIONAL_PAYMENT_LINKED'));

    const second=invoke('POST','/api/expenses',{body:{nature:'SANKI',vendor:'Rejected Paid Vendor',particulars:'Rejected after payment',amount:100,bill:'printed',billPhoto:'/api/expenses/photo/rejected-paid-bill.jpg',qrPhoto:'/api/expenses/photo/rejected-paid-qr.jpg',paymentType:'UPI'}}).body.expense;
    assert.equal(telegramRecordProvisionalPayment(second.id,'prashant',{amount:100,account:'Gagan Sir Cash',date:'2026-10-16',proof:'/api/expenses/photo/rejected-paid-proof.jpg',sourceKey:'telegram-payment:test:provisional-2'},{roles:['admin']}).success,true);
    const rejected=telegramRejectExpense(second.id,'prashant');assert.equal(rejected.success,true);assert.equal(rejected.expense.paymentResolutionRequired,true);
    const deletion=invoke('DELETE','/api/expenses/:id',{role:'owner',params:{id:second.id},body:{reason:'Should remain visible'}});assert.equal(deletion.status,409);assert.match(deletion.body.error,/real payment is already recorded/i);

    const telegramSource=fs.readFileSync(path.join(__dirname,'..','modules','telegram.js'),'utf8');assert.match(telegramSource,/Record payment now/);assert.match(telegramSource,/Which account actually paid/);assert.match(telegramSource,/Do not type or edit account numbers/);assert.match(telegramSource,/expense and category are still pending approval/i);
  }finally{fs.writeFileSync(file,baseline);}
});

test('Namita Personal bot expenses use separate Namita account and cash ledgers', () => {
  const upi=createTelegramPersonalExpense({username:'namita',amount:850,account:'0992',date:'2026-08-25',particulars:'Household shopping',vendor:'Local Store',ledger:'Shopping',proof:'/api/expenses/photo/namita-upi.jpg',sourceKey:'namita-upi-1'});
  assert.equal(upi.success,true);assert.equal(upi.expense.account,'Namita 5464');assert.equal(upi.expense.createdBy,'namita');
  const cash=createTelegramPersonalExpense({username:'namita',amount:300,account:'cash',date:'2026-08-25',particulars:'Household cash',vendor:'Local Store',ledger:'Household Staff',proof:'/api/expenses/photo/namita-cash.jpg',sourceKey:'namita-cash-1'});
  assert.equal(cash.success,true);assert.equal(cash.expense.account,'Namita Cash');
  const ownerCash=createTelegramPersonalExpense({username:'gaganlambasanki',amount:50,account:'Namita Cash',date:'2026-08-25',particulars:'Cash for Namita',vendor:'Namita',ledger:'Miscellaneous Personal',proof:'/api/expenses/photo/owner-namita-cash.jpg',sourceKey:'owner-namita-cash-1'});
  assert.equal(ownerCash.success,true);assert.equal(ownerCash.expense.account,'Namita Cash','an exact chosen cash ledger must not fall back to Gagan Personal Cash');
  const ownerReceipt=createTelegramPersonalReceipt({username:'gaganlambasanki',amount:75,account:'Namita Cash',date:'2026-08-25',source:'Cash returned',proof:'/api/expenses/photo/owner-namita-receipt.jpg',sourceKey:'owner-namita-receipt-1'});
  assert.equal(ownerReceipt.success,true);assert.equal(ownerReceipt.receipt.account,'Namita Cash');
  const source=fs.readFileSync(path.join(__dirname,'..','modules','telegram.js'),'utf8');assert.match(source,/isNamita/);assert.match(source,/Only the Owner can approve or settle PERSONAL expenses/);
});

test('Telegram resolves ambiguous Personal bank digits when funding Namita', () => {
  const transfer=telegramRecordNamitaTransfer('gaganlambasanki',{fromAccount:'7883',toAccount:'5464',amount:2500,date:'2026-08-25',proof:'/api/expenses/photo/namita-funding.jpg',note:'Household funds'});
  assert.equal(transfer.success,true);assert.equal(transfer.transfer.fromNature,'PERSONAL');assert.equal(transfer.transfer.fromAccount,'IndusInd Bank 7883');assert.equal(transfer.transfer.toAccount,'Namita 5464');assert.equal(transfer.transfer.classification,'internal_transfer');
});

test('native Telegram accounting actions reuse API permissions and ledger posting', () => {
  const owner={username:'gaganlambasanki',roles:['owner']},prashant={username:'prashant',roles:['admin']};
  const receipt=telegramApi('POST','/api/expenses/receipts',owner,{body:{nature:'SANKI',account:'3645',amount:250,source:'Telegram refund',receiptType:'refund',proof:'/api/expenses/photo/tg-receipt.jpg'}});
  assert.equal(receipt.success,true);
  assert.equal(receipt.receipt.account,'Prashant Axis 3645');
  const denied=telegramApi('POST','/api/expenses/receipts',prashant,{body:{nature:'SANKI',account:'3645',amount:250,source:'Not allowed',receiptType:'refund',proof:'/api/expenses/photo/tg-receipt.jpg'}});
  assert.equal(denied.status,403);
  const telegramSource=fs.readFileSync(path.join(__dirname,'..','modules','telegram.js'),'utf8');
  assert.match(telegramSource,/NATIVE_ACCOUNT_ACTIONS/);
  assert.match(telegramSource,/callback_data:'am:native-confirm'/);
  assert.match(telegramSource,/callback_data:'am:native-edit'/);
  assert.match(telegramSource,/callback_data:'am:native-cancel'/);
  assert.match(telegramSource,/After this, attach the payment\/proof screenshot/);
});

test('internal reconciliation flags malformed transfers and requires a recorded payment override', () => {
  const expenseFile = path.join(tempDir, 'expenses.json');
  const stored = JSON.parse(fs.readFileSync(expenseFile, 'utf8'));
  stored.transfers = stored.transfers || [];
  stored.transfers.push({ id:'TR-BROKEN', nature:'SANKI', fromAccount:'Counter Cash', toAccount:'Axis Bank 3448', amount:50, date:'2026-08-21', proof:'' });
  fs.writeFileSync(expenseFile, JSON.stringify(stored));
  const balances = invoke('GET', '/api/expenses/balances', { role:'owner', query:{nature:'SANKI'} });
  assert.equal(balances.status, 200);
  assert.equal(balances.body.accounts.find(x => x.name === 'Counter Cash').reconciled, false);

  const created = invoke('POST', '/api/expenses', { body:{vendor:'Override Vendor',amount:75,billPhoto:'/api/expenses/photo/bill.jpg',paymentType:'Cash'} });
  invoke('POST', '/api/expenses/:id', { params:{id:created.body.expense.id}, body:{ledger:'FOOD EXPENSE'}, role:'owner' });
  invoke('POST', '/api/expenses/:id/approve', { params:{id:created.body.expense.id}, role:'owner' });
  const blocked = invoke('POST', '/api/expenses/:id/pay', { params:{id:created.body.expense.id}, role:'owner', body:{account:'Counter Cash',paymentProof:'/api/expenses/photo/pay.jpg'} });
  assert.equal(blocked.status, 409);
  assert.equal(blocked.body.requiresOverride, true);
  const paid = invoke('POST', '/api/expenses/:id/pay', { params:{id:created.body.expense.id}, role:'owner', body:{account:'Counter Cash',paymentProof:'/api/expenses/photo/pay.jpg',reconciliationOverrideReason:'Urgent approved vendor payment'} });
  assert.equal(paid.status, 200);
  assert.equal(paid.body.expense.payments.at(-1).reconciliationOverrideReason, 'Urgent approved vendor payment');
});

test('finalized Paytm report shows outgoing settlement before the Axis bank link',()=>{
  const expenseStorePath=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseStorePath,'utf8')),baseline=JSON.parse(JSON.stringify(stored));
  stored.paytmVerifiedSettlements=[{id:'PTMV-PENDING',settlementId:'SET-PENDING',payoutId:'PAYOUT-PENDING',utr:'UTR-PENDING',settledDate:'2026-09-25',net:983.2,commission:10,platformFee:5,gst:1.8,nonCustomerAmount:0,finalizedAt:'2026-09-25T12:00:00Z'}];stored.paytmPayoutPostings=[];fs.writeFileSync(expenseStorePath,JSON.stringify(stored));
  let ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Paytm Settlement Clearing',from:'2026-09-25',to:'2026-09-25'}}).body,entries=ledger.entries;
  assert.equal(ledger.reconciledThrough,'','A finalization marker without detailed report and bank evidence cannot advance fully reconciled coverage');
  assert.equal(ledger.paytmCoverage.reportSettlementsThrough,'');
  const settlement=entries.find(x=>x.id==='PTMV-PENDING'),charges=entries.find(x=>x.id==='PTMV-PENDING/CHARGES');assert.equal(settlement.debit,983.2);assert.equal(settlement.reference,'UTR-PENDING');assert.equal(settlement.pendingBankLink,true);assert.equal(charges.debit,16.8);
  stored.paytmPayoutPostings=[{id:'PTMR-POST-PENDING',settlementId:'SET-PENDING',payoutId:'PAYOUT-PENDING',date:'2026-09-25',utr:'UTR-PENDING',net:983.2,commission:10,platformFee:5,gst:1.8,nonCustomerAmount:0,orderNumbers:[]}];fs.writeFileSync(expenseStorePath,JSON.stringify(stored));
  ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Paytm Settlement Clearing',from:'2026-09-25',to:'2026-09-25'}}).body;entries=ledger.entries;assert.equal(ledger.reconciledThrough,'','A posting marker alone does not replace source report verification');assert.equal(entries.some(x=>x.id==='PTMV-PENDING'),false,'verified preview is replaced, not duplicated, after bank posting');assert.equal(entries.find(x=>x.id==='PTMR-POST-PENDING').debit,983.2);assert.equal(entries.find(x=>x.id==='PTMR-POST-PENDING').paytmReconciliation.code,'report_pending');
  fs.writeFileSync(expenseStorePath,JSON.stringify(baseline));
});

test('detailed Paytm settlement supersedes the matching legacy row without double counting',()=>{
  const expenseStorePath=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseStorePath,'utf8')),baseline=JSON.parse(JSON.stringify(stored));
  stored.paytmSettlements=[{id:'PTM-LEGACY-DUP',date:'2026-09-13',bankAccount:'Axis Bank 3448',bankReference:'PB0315980809',netAmount:23329.19,grossAmount:23329.19,chargeAmount:0}];
  stored.paytmVerifiedSettlements=[{id:'PTMV-DETAILED-DUP',settlementId:'SET-DUP',payoutId:'PAYOUT-DUP',utr:'PB0315980809',settledDate:'2026-09-13',net:23329.19,commission:100,platformFee:20,gst:21.6,nonCustomerAmount:0,finalizedAt:'2026-09-13T12:00:00Z'}];stored.paytmPayoutPostings=[];fs.writeFileSync(expenseStorePath,JSON.stringify(stored));
  const entries=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Paytm Settlement Clearing',from:'2026-09-13',to:'2026-09-13'}}).body.entries;
  const settlementRows=entries.filter(x=>x.kind==='paytm_settlement'&&x.reference==='PB0315980809');assert.equal(settlementRows.length,1);assert.equal(settlementRows[0].id,'PTMV-DETAILED-DUP');assert.equal(settlementRows[0].debit,23329.19);
  assert.equal(entries.filter(x=>x.kind==='paytm_charge'&&x.reference==='PB0315980809').length,1);
  const axisLedger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448',to:'2026-09-13'}}).body,axisSummary=invoke('GET','/api/expenses/balances',{role:'owner',query:{nature:'SANKI',to:'2026-09-13'}}).body.accounts.find(x=>x.name==='Axis Bank 3448');
  const kinds=axisLedger.entries.reduce((out,x)=>(out[x.kind]=Math.round(((out[x.kind]||0)+Number(x.credit||0)-Number(x.debit||0))*100)/100,out),{});assert.equal(axisSummary.balance,axisLedger.balance,'top balance and detailed ledger use the same Paytm settlement credits '+JSON.stringify(kinds));
  fs.writeFileSync(expenseStorePath,JSON.stringify(baseline));
});

test('reviewed Paytm report payout supersedes its legacy settlement before finalization',()=>{
  const expenseStorePath=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseStorePath,'utf8')),baseline=JSON.parse(JSON.stringify(stored));
  stored.paytmSettlements=[{id:'PTM-LEGACY-REVIEWED-DUP',date:'2026-10-01',bankAccount:'Axis Bank 3448',bankReference:'PB0322558559',netAmount:4492.54,grossAmount:4547,chargeAmount:54.46}];
  stored.paytmVerifiedSettlements=[];stored.paytmPayoutPostings=[];
  stored.paytmReportTransactions={'TX-REVIEWED-DUP':{transactionId:'TX-REVIEWED-DUP',date:'2026-10-01',amount:4547,commission:20,platformFee:20,gst:14.46,settledAmount:4492.54,payoutId:'PB0322558559',utr:'PB0322558559',settledDate:'2026-10-01',isCustomerPayment:true}};
  stored.paytmManualResolutions={'TX-REVIEWED-DUP':{transactionId:'TX-REVIEWED-DUP',type:'manual_sale',amount:4547,recordId:'REC-REVIEWED-DUP'}};
  stored.receipts=(stored.receipts||[]).concat({id:'REC-REVIEWED-DUP',nature:'SANKI',account:'Paytm Settlement Clearing',amount:4547,date:'2026-10-01',proof:'/api/expenses/photo/reviewed-duplicate.jpg',paytmTransactionId:'TX-REVIEWED-DUP'});
  fs.writeFileSync(expenseStorePath,JSON.stringify(stored));
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Paytm Settlement Clearing',from:'2026-10-01',to:'2026-10-01'}}).body;
  const settlementRows=ledger.entries.filter(x=>x.kind==='paytm_settlement'&&x.reference==='PB0322558559');assert.equal(settlementRows.length,1);assert.match(settlementRows[0].id,/^PTMV-REVIEWED-/);assert.equal(settlementRows[0].debit,4492.54);
  assert.equal(ledger.entries.filter(x=>x.kind==='paytm_charge'&&x.reference==='PB0322558559').length,1);
  fs.writeFileSync(expenseStorePath,JSON.stringify(baseline));
});

test('Prashant Axis 3645 top balance matches its detailed running balance',()=>{
  const storeFile=path.join(path.dirname(process.env.DATA_PATH),'expenses.json'),original=fs.readFileSync(storeFile,'utf8'),baseline=JSON.parse(original);
  baseline.adjustments.push({id:'ADJ-EXCLUDED-3645',nature:'SANKI',account:'Prashant Axis 3645',amount:-18826.75,date:'2026-09-01',accountingExcluded:true});
  fs.writeFileSync(storeFile,JSON.stringify(baseline));
  const query={nature:'SANKI',to:'2026-09-29'},ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{...query,account:'Prashant Axis 3645'}}).body,summary=invoke('GET','/api/expenses/balances',{role:'owner',query}).body.accounts.find(x=>x.name==='Prashant Axis 3645');
  const kinds=ledger.entries.reduce((out,x)=>(out[x.kind]=Math.round(((out[x.kind]||0)+Number(x.credit||0)-Number(x.debit||0))*100)/100,out),{});assert.equal(summary.balance,ledger.balance,'3645 summary and ledger differ '+JSON.stringify(kinds));
  assert.equal(ledger.entries.some(x=>x.id==='ADJ-EXCLUDED-3645'),false);
  fs.writeFileSync(storeFile,original);
});

test('Axis Bank 3448 top balance matches its detailed running balance',()=>{
  const query={nature:'SANKI',to:'2026-09-29'},ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{...query,account:'Axis Bank 3448'}}).body,summary=invoke('GET','/api/expenses/balances',{role:'owner',query}).body.accounts.find(x=>x.name==='Axis Bank 3448');
  assert.equal(summary.statementBalance,ledger.statementBalance);
  assert.equal(summary.balance,ledger.balance);
});

test('screenshot reconciliation rejects OCR-created years and account-sized amounts row by row',()=>{
  const {statementScreenshotRowIsPlausible}=require('../modules/expenses');
  assert.equal(statementScreenshotRowIsPlausible({date:'2026-08-28',debit:1500,credit:0,balance:75010.5}),true);
  assert.equal(statementScreenshotRowIsPlausible({date:'2001-09-26',debit:2000,credit:0,balance:75010.5}),false);
  assert.equal(statementScreenshotRowIsPlausible({date:'2026-08-28',debit:214607353136,credit:0,balance:75010.5}),false);
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/Review note:/);assert.match(html,/msg bad multiline/);
});

test('IndusInd statement screenshots ignore reference digits and infer blank debit/credit columns',()=>{
  const {statementScreenshotRowIsPlausible}=require('../modules/expenses');
  const rows=parseBankStatementText(`2026-08-25  R/KKBKR52026082500 p 200000  281650.4
750786/KKBK0000958
/NVIKK BEAUTY
2026-08-25 UPI/612835748021/DR - 3000 81650.4
/GAGA/ICIC/tforsamast1@ybl
2026-09-10 UPI/314330460489/DR - 2000 1631.5
2026-09-09 UPI/314278065346/DR - 860 36315
2026-09-08 UPI/215174457477/DR - 1300 4491.5`);
  assert.deepEqual(rows.slice(0,2).map(x=>({date:x.date,debit:x.debit,credit:x.credit,balance:x.balance})),[
    {date:'2026-08-25',debit:0,credit:200000,balance:281650.4},
    {date:'2026-08-25',debit:3000,credit:0,balance:81650.4}
  ]);
  assert.equal(rows[3].balance,3631.5,'repairs a decimal point dropped by OCR from the running balance');
  assert.equal(rows.every(statementScreenshotRowIsPlausible),true);
});

test('split Shopify sales credit only the cash portion and Admin corrections require Owner approval',()=>{
  fs.writeFileSync(path.join(tempDir,'orders.json'),JSON.stringify({orders:{
    split:{id:'split',name:'#SPLIT',orderNumber:9901,createdAt:'2026-09-12T10:00:00Z',channel:'POS',financialStatus:'paid',paymentGateways:['Cash','Paytm'],total:50000,paytmAmount:25000,refundAmount:0}
  }}));
  let cash=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Counter Cash',from:'2026-09-12',to:'2026-09-12'},role:'owner'}).body.entries;
  assert.equal(cash.some(x=>x.id==='SHOPIFY/split'),false,'unknown cash amount is not guessed');
  const requested=invoke('POST','/api/expenses/sale-allocation',{role:'admin',body:{saleId:'SHOPIFY/split',cashAmount:25000,reason:'Customer paid half cash and half UPI'}});
  assert.equal(requested.status,200);assert.equal(requested.body.approved,false);
  cash=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Counter Cash',from:'2026-09-12',to:'2026-09-12'},role:'owner'}).body.entries;
  assert.equal(cash.some(x=>x.id==='SHOPIFY/split'),false,'Admin request cannot change the ledger before Owner approval');
  const adminBlocked=invoke('POST','/api/expenses/requests/:id/decide',{role:'admin',params:{id:requested.body.request.id},body:{approve:true}});assert.equal(adminBlocked.status,403);
  const approved=invoke('POST','/api/expenses/requests/:id/decide',{role:'owner',params:{id:requested.body.request.id},body:{approve:true}});assert.equal(approved.status,200);
  cash=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Counter Cash',from:'2026-09-12',to:'2026-09-12'},role:'owner'}).body.entries;
  const clearing=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account:'Paytm Settlement Clearing',from:'2026-09-12',to:'2026-09-12'},role:'owner'}).body.entries;
  assert.equal(cash.find(x=>x.id==='SHOPIFY/split').credit,25000);assert.equal(clearing.find(x=>x.id==='PAYTM-RECEIPTS/2026-09-12').connectedSales.find(x=>x.id==='SHOPIFY/split/NONCASH').amount,25000);
  const stored=JSON.parse(fs.readFileSync(path.join(tempDir,'expenses.json'),'utf8'));assert.equal(stored.saleAllocationOverrides['SHOPIFY/split'].gross,50000);assert.equal(stored.auditLog.at(-2).action,'SALE_ALLOCATION_CORRECTED');assert.equal(stored.auditLog.at(-2).after.requestedBy,'prashant');
});

test('IndusInd 8181 is a complete SANKI bank account from 5 September 2026',()=>{
  const config=invoke('GET','/api/expenses/config',{role:'admin'}).body;
  assert.ok(config.accountsByNature.SANKI.includes('IndusInd Bank 8181'));
  const balances=invoke('GET','/api/expenses/balances',{role:'admin',query:{nature:'SANKI',from:'2026-09-05',to:'2026-09-05'}}).body,account=balances.accounts.find(x=>x.name==='IndusInd Bank 8181');
  assert.equal(account.opening,0);assert.equal(account.balance,0);
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'admin',query:{nature:'SANKI',account:'IndusInd Bank 8181',from:'2026-09-05',to:'2026-09-05'}});assert.equal(ledger.status,200);
  const statements=invoke('GET','/api/expenses/bank-statements',{role:'admin',query:{nature:'SANKI',account:'IndusInd Bank 8181'}});assert.equal(statements.status,200);
  const stored=JSON.parse(fs.readFileSync(path.join(tempDir,'expenses.json'),'utf8'));assert.equal(stored.openingBalances['IndusInd Bank 8181'],0);assert.equal(stored.openingBalanceDates['IndusInd Bank 8181'],'2026-09-05');assert.ok(stored.oneTimeMigrations['register-indusind-8181-sanki-opening-2026-09-05']);
});

test('only the Owner can set a dated custom opening balance with an audit reason',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),before=JSON.parse(fs.readFileSync(expenseFile,'utf8'));before.bankReconciliationDrafts=before.bankReconciliationDrafts||{};before.bankReconciliationDrafts['OPENING-LIVE']={id:'OPENING-LIVE',nature:'SANKI',account:'Prashant Axis 3645',transactions:[],summary:{from:'2026-09-06',to:'2026-09-06',closingBalance:0},originalStatementPeriod:{from:'2026-09-06',to:'2026-09-06'},resolutions:{},openingResolution:{amount:999,reason:'stale'}};fs.writeFileSync(expenseFile,JSON.stringify(before));
  const denied=invoke('POST','/api/expenses/balances',{role:'admin',body:{nature:'SANKI',setOpening:{account:'Prashant Axis 3645',amount:-123.45,effectiveDate:'2026-09-06',reason:'Owner correction'}}});
  assert.equal(denied.status,403);
  const missingReason=invoke('POST','/api/expenses/balances',{role:'owner',body:{nature:'SANKI',setOpening:{account:'Prashant Axis 3645',amount:0,effectiveDate:'2026-09-06'}}});
  assert.equal(missingReason.status,400);
  const saved=invoke('POST','/api/expenses/balances',{role:'owner',body:{nature:'SANKI',setOpening:{account:'Prashant Axis 3645',amount:-123.45,effectiveDate:'2026-09-06',reason:'Verified from opening statement'}}});
  assert.equal(saved.status,200);
  const stored=JSON.parse(fs.readFileSync(path.join(tempDir,'expenses.json'),'utf8'));
  assert.equal(stored.openingBalances['Prashant Axis 3645'],-123.45);
  assert.equal(stored.openingBalanceDates['Prashant Axis 3645'],'2026-09-06');
  assert.equal(stored.bankReconciliationDrafts['OPENING-LIVE'].openingResolution,undefined,'active reconciliation immediately follows the Owner opening');
  assert.equal(stored.bankReconciliationDrafts['OPENING-LIVE'].openingBalanceUpdatedBy,'owner-user');
  const event=stored.auditLog.filter(x=>x.action==='OPENING_BALANCE_CHANGED'&&x.subjectId==='Prashant Axis 3645').at(-1);
  assert.equal(event.note,'Verified from opening statement');
  assert.deepEqual(event.after,{amount:-123.45,effectiveDate:'2026-09-06'});
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/cfg\.isOwner\?'<button class="btn mini ghost" onclick="openOpeningBalance/);
});

test('opening balance is brought forward before every dated ledger movement',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),account='Opening Balance Test Cash';
  stored.accounts=Array.from(new Set([].concat(stored.accounts||[],account)));
  stored.openingBalances=stored.openingBalances||{};stored.openingBalanceDates=stored.openingBalanceDates||{};
  stored.openingBalances[account]=29000;stored.openingBalanceDates[account]='2026-09-11';
  stored.adjustments=stored.adjustments||[];
  stored.adjustments.push({id:'ADJ-OPENING-RECEIPT',nature:'SANKI',account,date:'2026-09-08',amount:71500,note:'Earlier receipt'});
  stored.adjustments.push({id:'ADJ-OPENING-TRANSFER',nature:'SANKI',account,date:'2026-09-10',amount:300000,note:'Earlier transfer'});
  stored.adjustments.push({id:'ADJ-OPENING-SALARY',nature:'SANKI',account,date:'2026-09-11',amount:-15000,note:'Salary debit'});
  fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account}}).body;
  assert.equal(ledger.entries.find(x=>x.id==='OPENING').balance,29000);
  assert.equal(ledger.entries.find(x=>x.id==='ADJ-OPENING-RECEIPT').balance,100500);
  assert.equal(ledger.entries.find(x=>x.id==='ADJ-OPENING-TRANSFER').balance,400500);
  assert.equal(ledger.entries.find(x=>x.id==='ADJ-OPENING-SALARY').balance,385500);
  assert.equal(ledger.balance,385500);
});

test('later reconciliation periods use the finalized cutoff and do not re-reconcile overlap',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),account='Axis Bank 3448',id='BRD-CONTINUOUS';
  stored.openingBalances=stored.openingBalances||{};stored.openingBalances[account]=1000;stored.adjustments=stored.adjustments||[];stored.adjustments.push({id:'ADJ-CONTINUOUS',nature:'SANKI',account,date:'2026-09-04',amount:-50,note:'New period debit'});
  stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={reconciledThrough:'2026-09-03',transactions:{old:{id:'BTX-OLD',date:'2026-09-03',debit:100,credit:0,reference:'OLD'}},imports:[],lastReconciliation:{through:'2026-09-03',closingBalance:900}};
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,transactions:[{date:'2026-09-03',description:'Overlap',reference:'OLD',debit:100,credit:0,balance:900},{date:'2026-09-04',description:'New row',reference:'NEW',debit:50,credit:0,balance:850}],summary:{from:'2026-09-03',to:'2026-09-04',openingBalance:1000,closingBalance:850,totalDebits:150,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',createdAt:new Date().toISOString()};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}}).body;
  assert.equal(view.continuityCutoff,'2026-09-03');assert.equal(view.effectiveFrom,'2026-09-04');
  assert.equal(view.currentOpening,900);assert.equal(view.ledgerClosing,850);assert.equal(view.balanceDifference,0);
  assert.equal(view.rows.find(x=>x.id==='bank-0').status,'already_reconciled');
  assert.equal(view.rows.find(x=>x.id==='bank-1').status,'matched');
});

test('a reversal wholly inside finalized overlap cannot create a hidden remaining entry',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),account='Overlap Reversal Test Bank',id='BRD-FINALIZED-REVERSAL-OVERLAP';
  const finalizedReversal={date:'2026-09-03',description:'BANK REVERSAL',reference:'REV-OLD',debit:0,credit:100,balance:1000,reversal:true};
  stored.accounts=Array.from(new Set([].concat(stored.accounts||[],account)));
  stored.openingBalances=stored.openingBalances||{};stored.openingBalances[account]=900;
  stored.adjustments=stored.adjustments||[];stored.adjustments.push({id:'ADJ-REV-NEXT',nature:'SANKI',account,date:'2026-09-04',amount:-50,note:'New period debit'});
  stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={reconciledThrough:'2026-09-03',transactions:{old:{...finalizedReversal,id:'BTX-REV-OLD'}},imports:[],lastReconciliation:{through:'2026-09-03',closingBalance:1000}};
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,transactions:[finalizedReversal,{date:'2026-09-04',description:'New debit',reference:'NEW',debit:50,credit:0,balance:950}],summary:{from:'2026-09-03',to:'2026-09-04',openingBalance:900,closingBalance:950,totalDebits:50,totalCredits:100,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',createdAt:new Date().toISOString()};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}}).body;
  assert.equal(view.rows.find(x=>x.id==='bank-0').status,'already_reconciled');
  assert.equal(view.rows.find(x=>x.id==='bank-0').reversalReviewRequired,false);
  assert.equal(view.rows.find(x=>x.id==='bank-1').status,'matched');
  assert.equal(view.transactionUnresolved,0);assert.equal(view.reconciliationConflictCount,0);assert.deepEqual(view.reconciliationConflicts,[]);
  assert.equal(view.unresolved,0);assert.equal(view.balanceDifference,0);assert.equal(view.canFinalize,true);
});

test('an already-finalized cutoff deposit is not added to the next reconciliation closing balance again',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),account='Cutoff Overlap Test Bank',id='BRD-INDUS-CUTOFF-OVERLAP';
  stored.transfers=(stored.transfers||[]).filter(x=>x.id!=='TR-CUTOFF-7000');stored.transfers.push({id:'TR-CUTOFF-7000',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Axis Bank 3448',toAccount:account,amount:7000,date:'2026-10-05',bankReference:'627816014112',createdAt:'2026-10-06T07:00:00.000Z'});
  stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={reconciledThrough:'2026-10-05',transactions:{old:{id:'BTX-OLD-7000',date:'2026-10-05',description:'IMPS BHARAT SAMAST GARMENTS',reference:'627816014112',debit:0,credit:7000,balance:2633.67}},imports:[{id:'BST-PRIOR-INDUS',reconciliationRows:[]}],lastReconciliation:{through:'2026-10-05',closingBalance:747.67}};
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,transactions:[{date:'2026-10-05',description:'IMPS BHARAT SAMAST GARMENTS',reference:'627816014112',debit:0,credit:7000,balance:2633.67},{date:'2026-10-06',description:'UPI PRASHANT AXIS',reference:'627976222553',debit:150,credit:0,balance:597.67}],summary:{from:'2026-10-05',to:'2026-10-06',openingBalance:747.67,closingBalance:597.67,totalDebits:150,totalCredits:7000,validated:true},resolutions:{'bank-1':{action:'create_internal_transfer',reason:'For expenses',otherAccount:'Prashant Axis 3645'}},matchingPolicy:'balanced_date_amount_v5',createdAt:new Date().toISOString()};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const first=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}}).body,second=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}}).body;
  assert.equal(first.rows.find(x=>x.id==='bank-0').status,'already_reconciled');assert.equal(first.rows.some(x=>x.app&&x.app.id==='TR-CUTOFF-7000'),false);
  assert.equal(first.ledgerClosing,597.67);assert.equal(first.balanceDifference,0);assert.equal(first.canFinalize,true);
  assert.equal(second.ledgerClosing,first.ledgerClosing);assert.equal(second.balanceDifference,first.balanceDifference);assert.equal(second.linkCandidates.some(x=>x.id==='TR-CUTOFF-7000'),false);
});

test('cutoff overlap never consumes a ledger entry already reserved by a current decision',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),account='Cutoff Same Amount Test Bank',id='BRD-CUTOFF-SAME-AMOUNT';
  stored.transfers=(stored.transfers||[]).filter(x=>!['TR-PRIOR-7000','TR-CURRENT-7000'].includes(x.id));stored.transfers.push({id:'TR-CURRENT-7000',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Axis Bank 3448',toAccount:account,amount:7000,date:'2026-10-05',bankReference:'NEW-7000',createdAt:'2026-10-05T08:00:00.000Z'},{id:'TR-PRIOR-7000',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Counter Cash',toAccount:account,amount:7000,date:'2026-10-05',createdAt:'2026-10-06T08:00:00.000Z'});
  stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={reconciledThrough:'2026-10-05',transactions:{old:{id:'BTX-OLD-SAME-AMOUNT',date:'2026-10-05',description:'OLD DEPOSIT',reference:'OLD-7000',debit:0,credit:7000,balance:0}},imports:[],lastReconciliation:{through:'2026-10-05',closingBalance:0}};
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,transactions:[{date:'2026-10-05',description:'OLD DEPOSIT',reference:'OLD-7000',debit:0,credit:7000,balance:0},{date:'2026-10-05',description:'NEW DEPOSIT',reference:'NEW-7000',debit:0,credit:7000,balance:7000}],summary:{from:'2026-10-05',to:'2026-10-06',openingBalance:0,closingBalance:7000,totalDebits:0,totalCredits:14000,validated:true},resolutions:{'bank-1':{action:'accept_match',reason:'Current transfer',appId:'TR-CURRENT-7000'}},matchingPolicy:'balanced_date_amount_v5',createdAt:new Date().toISOString()};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}}).body;
  assert.equal(view.rows.find(x=>x.id==='bank-0').status,'already_reconciled');assert.equal(view.rows.find(x=>x.id==='bank-1').app.id,'TR-CURRENT-7000');assert.equal(view.rows.some(x=>x.app&&x.app.id==='TR-PRIOR-7000'),false);
  assert.equal(view.ledgerClosing,7000);assert.equal(view.balanceDifference,0);
});

test('a new Axis transaction on the cutoff date matches a late ledger entry and ignores the prior automatic fee',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),account='Axis Bank 3448',id='BRD-CUTOFF-NEW';
  stored.transfers=(stored.transfers||[]).filter(x=>!['TR-CUTOFF-LATE','TR-CUTOFF-PRIOR-DEPOSIT'].includes(x.id));stored.transfers.push({id:'TR-CUTOFF-LATE',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Arshpreet 1919',amount:10000,date:'2026-10-01',classification:'salary_advance',createdAt:'2026-10-01T21:00:00.000Z'},{id:'TR-CUTOFF-PRIOR-DEPOSIT',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Counter Cash',toAccount:account,amount:23000,date:'2026-10-01',classification:'internal_transfer',createdAt:'2026-10-01T22:00:00.000Z'});
  stored.adjustments=stored.adjustments||[];stored.adjustments.push({id:'ADJ-CUTOFF-OLD-FEE',nature:'SANKI',account,date:'2026-10-01',amount:-5.9,note:'Axis automatic transfer charge ₹5.90',automaticAxisTransferCharge:true,reconciliationDraft:'BRD-PRIOR',bankRowId:'bank-0',createdAt:'2026-10-01T20:35:00.000Z'});
  stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={reconciledThrough:'2026-10-01',transactions:{old:{id:'BTX-OLD-DEPOSIT',date:'2026-10-01',debit:0,credit:23000,reference:'CASH-DEPOSIT'}},imports:[{id:'BST-PRIOR',reconciliationRows:[{id:'bank-0',linkedRecordIds:['TR-OLD']}]}],lastReconciliation:{through:'2026-10-01',closingBalance:220000}};
  stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,transactions:[{date:'2026-10-01',description:'THIRD PARTY CASH DEP',reference:'CASH-DEPOSIT',debit:0,credit:23000,balance:220000},{date:'2026-10-01',description:'IMPS ARSHPREET SINGH ARO',reference:'NEW-ARSH',debit:10005.90,credit:0,balance:209994.10}],summary:{from:'2026-10-01',to:'2026-10-02',openingBalance:197000,closingBalance:209994.10,totalDebits:10005.90,totalCredits:23000,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',createdAt:new Date().toISOString()};
  fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const view=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId:id,account}}).body,row=view.rows.find(x=>x.id==='bank-1');
  assert.equal(view.rows.find(x=>x.id==='bank-0').status,'already_reconciled');assert.equal(view.rows.some(x=>x.app&&x.app.id==='TR-CUTOFF-PRIOR-DEPOSIT'),false);
  assert.equal(row.status,'matched');assert.equal(row.app.id,'TR-CUTOFF-LATE');assert.equal(row.axisTransferCharge,true);assert.equal(row.chargeAmount,5.9);
  assert.equal(view.balanceDifference,0);assert.equal(view.linkCandidates.some(x=>['ADJ-CUTOFF-OLD-FEE','TR-CUTOFF-PRIOR-DEPOSIT'].includes(x.id)),false);
});

test('cutoff import identity includes running balance when otherwise identical rows repeat',()=>{
  const account='Axis Cutoff Balance Identity 3448',prior={date:'2026-10-01',description:'Repeated transfer',reference:'SAME-REF',debit:100,credit:0,balance:900},newRow={...prior,balance:800},store={bankStatements:{[account]:{reconciledThrough:'2026-10-01',transactions:{prior},imports:[]}}},draft={nature:'SANKI',account,transactions:[newRow,prior],summary:{from:'2026-10-01',to:'2026-10-01'}};
  const plan=bankFinalizationImportPlan(store,draft);
  assert.deepEqual(plan.rows.map(item=>item.index),[0],'the new balance-₹800 occurrence must not consume the finalized balance-₹900 occurrence');
});

test('cutoff import identity keeps descriptions when bank references are generic',()=>{
  const account='Axis Cutoff Description Identity 3448',alice={date:'2026-10-01',description:'UPI ALICE',reference:'UPI',debit:100,credit:0,balance:900},carol={...alice,description:'UPI CAROL'},reversal={date:'2026-10-01',description:'REVERSAL',reference:'REV',debit:0,credit:100,balance:1000},store={bankStatements:{[account]:{reconciledThrough:'2026-10-01',transactions:{alice:{...alice,firstSeenImport:'BST-OLD'}},imports:[]}}},draft={nature:'SANKI',account,transactions:[carol,reversal,alice],summary:{from:'2026-10-01',to:'2026-10-01'}};
  const plan=bankFinalizationImportPlan(store,draft);
  assert.deepEqual(plan.rows.map(item=>item.index),[0,1],'CAROL and the reversal are new; the previously finalized ALICE row remains the overlap');
});

test('legacy cutoff rows without narration or balance match only one unique statement row',()=>{
  const account='Axis Legacy Cutoff Identity 3448',legacy={date:'2026-10-01',reference:'UPI',debit:100,credit:0},alice={...legacy,description:'UPI ALICE',balance:900},carol={...legacy,description:'UPI CAROL',balance:800};
  const unique=bankFinalizationImportPlan({bankStatements:{[account]:{reconciledThrough:'2026-10-01',transactions:{legacy},imports:[]}}},{nature:'SANKI',account,transactions:[alice],summary:{from:'2026-10-01',to:'2026-10-01'}});assert.deepEqual(unique.rows,[]);
  const ambiguous=bankFinalizationImportPlan({bankStatements:{[account]:{reconciledThrough:'2026-10-01',transactions:{legacy},imports:[]}}},{nature:'SANKI',account,transactions:[alice,carol],summary:{from:'2026-10-01',to:'2026-10-01'}});assert.match(ambiguous.error,/could not be matched uniquely/);assert.deepEqual(ambiguous.rows,[]);
});

test('narration drift at an overlap fails closed instead of duplicating a bank row',()=>{
  const account='Axis Narration Drift Guard 3448',prior={date:'2026-10-01',description:'UPI ALICE',reference:'UPI',debit:100,credit:0,balance:900},changed={...prior,description:'UPI ALICE LIMITED'},store={bankStatements:{[account]:{reconciledThrough:'2026-10-01',transactions:{prior},imports:[]}}},draft={nature:'SANKI',account,transactions:[changed],summary:{from:'2026-10-01',to:'2026-10-01'}};
  const plan=bankFinalizationImportPlan(store,draft);assert.match(plan.error,/could not be matched uniquely|narration changed/);assert.deepEqual(plan.rows,[]);
  const mergeStore={bankReconciliationDrafts:{one:{id:'one',nature:'SANKI',account,createdAt:'2026-10-01T00:00:00Z',transactions:[prior],resolutions:{},summary:{from:'2026-10-01',to:'2026-10-01'}},two:{id:'two',nature:'SANKI',account,createdAt:'2026-10-02T00:00:00Z',transactions:[changed],resolutions:{},summary:{from:'2026-10-01',to:'2026-10-01'}}}},mergeBefore=JSON.stringify(mergeStore);assert.equal(mergeActiveBankReconciliationDrafts(mergeStore,account,'SANKI'),null);assert.equal(JSON.stringify(mergeStore),mergeBefore);
  const extending={id:'extend',nature:'SANKI',account,transactions:[changed],resolutions:{},summary:{from:'2026-10-01',to:'2026-10-01'}},extendStore={bankStatements:{[account]:{reconciledThrough:'2026-10-02',transactions:{prior},imports:[]}}},extendBefore=JSON.stringify(extending);assert.equal(extendPendingDraftThroughFinalizedCoverage(extendStore,extending),false);assert.equal(JSON.stringify(extending),extendBefore);
});

test('finalization keeps same-amount generic-reference rows linked to their strong bank identity',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),hadExpenseFile=fs.existsSync(expenseFile),backup=hadExpenseFile?fs.readFileSync(expenseFile,'utf8'):'',stored=backup?JSON.parse(backup):{},account='Axis Finalized Identity 3448',id='BRD-FINALIZED-IDENTITY',date='2026-10-04';
  try{
    stored.transfers=Array.isArray(stored.transfers)?stored.transfers:[];stored.transfers.push(
      {id:'TR-FINALIZED-ALICE',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Alice Test',amount:100,date,bankReference:'UPI',createdAt:'2026-10-04T10:00:00.000Z'},
      {id:'TR-FINALIZED-CAROL',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Carol Test',amount:100,date,bankReference:'UPI',createdAt:'2026-10-04T10:01:00.000Z'}
    );
    stored.openingBalances=stored.openingBalances||{};stored.openingBalances[account]=1000;stored.bankStatements=stored.bankStatements||{};delete stored.bankStatements[account];stored.bankDateOverrides=stored.bankDateOverrides||{};delete stored.bankDateOverrides['TR-FINALIZED-ALICE'];delete stored.bankDateOverrides['TR-FINALIZED-CAROL'];
    stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,createdAt:'2026-10-04T11:00:00.000Z',createdBy:'owner-user',transactions:[
      {date,description:'UPI ALICE',reference:'UPI',debit:100,credit:0,balance:900},
      {date,description:'UPI CAROL',reference:'UPI',debit:100,credit:0,balance:800}
    ],summary:{from:date,to:date,openingBalance:1000,closingBalance:800,totalDebits:200,totalCredits:0,validated:true},resolutions:{
      'bank-0':{action:'accept_match',appId:'TR-FINALIZED-ALICE',reason:'Alice reviewed',by:'owner-user'},
      'bank-1':{action:'accept_match',appId:'TR-FINALIZED-CAROL',reason:'Carol reviewed',by:'owner-user'}
    },matchingPolicy:'balanced_date_amount_v5'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const finalized=invokeThroughRouter('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:id}});assert.equal(finalized.status,200,JSON.stringify(finalized.body));
    const after=JSON.parse(fs.readFileSync(expenseFile,'utf8')),book=after.bankStatements[account],bankRows=Object.values(book.transactions),alice=bankRows.find(row=>row.description==='UPI ALICE'),carol=bankRows.find(row=>row.description==='UPI CAROL'),record=(book.imports||[]).find(row=>row.draftId===id),carolReport=(record.reconciliationRows||[]).find(row=>row.id==='bank-1');
    assert.ok(alice&&carol);assert.notEqual(alice.id,carol.id);assert.equal(after.bankDateOverrides['TR-FINALIZED-ALICE'].bankTransactionId,alice.id);assert.equal(after.bankDateOverrides['TR-FINALIZED-CAROL'].bankTransactionId,carol.id);assert.equal(carolReport.bank.transactionId,carol.id);
  }finally{if(hadExpenseFile)fs.writeFileSync(expenseFile,backup);else fs.rmSync(expenseFile,{force:true});}
});

test('finalization keeps a byte-identical cutoff overlap distinct from its new occurrence',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),hadExpenseFile=fs.existsSync(expenseFile),backup=hadExpenseFile?fs.readFileSync(expenseFile,'utf8'):'',stored=backup?JSON.parse(backup):{},account='Axis Identical Cutoff Identity 3448',id='BRD-IDENTICAL-CUTOFF',date='2026-10-05',priorImportId='BST-IDENTICAL-CUTOFF-OLD',bank={date,description:'UPI ALICE',reference:'UPI',debit:100,credit:0,balance:900},priorBank={...bank,id:'BTX-IDENTICAL-CUTOFF-OLD',firstSeenImport:priorImportId,lastSeenImport:priorImportId};
  try{
    stored.transfers=(stored.transfers||[]).filter(row=>!['TR-IDENTICAL-CUTOFF-OLD','TR-IDENTICAL-CUTOFF-NEW'].includes(row.id));stored.transfers.push(
      {id:'TR-IDENTICAL-CUTOFF-OLD',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Alice Old',amount:100,date,bankReference:'UPI',createdAt:'2026-10-05T09:00:00.000Z'},
      {id:'TR-IDENTICAL-CUTOFF-NEW',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Alice New',amount:100,date,bankReference:'UPI',createdAt:'2026-10-05T10:00:00.000Z'}
    );
    stored.openingBalances=stored.openingBalances||{};stored.openingBalances[account]=1000;stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={reconciledThrough:date,transactions:{old:priorBank},imports:[{id:priorImportId,draftId:'BRD-IDENTICAL-CUTOFF-OLD',from:date,to:date,rows:1,finalizedAt:'2026-10-05T09:30:00.000Z',reconciliationRows:[{id:'bank-0',bank:{...bank,transactionId:priorBank.id},linkedRecordIds:['TR-IDENTICAL-CUTOFF-OLD']}]}]};
    stored.bankDateOverrides=stored.bankDateOverrides||{};delete stored.bankDateOverrides['TR-IDENTICAL-CUTOFF-NEW'];stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,createdAt:'2026-10-05T11:00:00.000Z',createdBy:'owner-user',transactions:[{...bank},{...bank}],summary:{from:date,to:date,openingBalance:1000,closingBalance:800,totalDebits:200,totalCredits:0,validated:true},resolutions:{'bank-1':{action:'accept_match',appId:'TR-IDENTICAL-CUTOFF-NEW',reason:'Second occurrence reviewed',by:'owner-user'}},matchingPolicy:'balanced_date_amount_v5'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const finalized=invokeThroughRouter('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:id}});assert.equal(finalized.status,200,JSON.stringify(finalized.body));
    const after=JSON.parse(fs.readFileSync(expenseFile,'utf8')),book=after.bankStatements[account],newBank=Object.values(book.transactions).find(row=>row.reconciliationDraftId===id&&row.reconciliationDraftRowIndex===1),record=(book.imports||[]).find(row=>row.draftId===id),report=(record.reconciliationRows||[]).find(row=>row.id==='bank-1');
    assert.ok(newBank);assert.notEqual(newBank.id,priorBank.id);assert.equal(after.bankDateOverrides['TR-IDENTICAL-CUTOFF-NEW'].bankTransactionId,newBank.id);assert.equal(report.bank.transactionId,newBank.id);
  }finally{if(hadExpenseFile)fs.writeFileSync(expenseFile,backup);else fs.rmSync(expenseFile,{force:true});}
});

test('newest-first spreadsheets create a draft from the verified chronological balances',async()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),hadExpenseFile=fs.existsSync(expenseFile),backup=hadExpenseFile?fs.readFileSync(expenseFile,'utf8'):'',source=path.join(tempDir,'bank-statement-drafts','newest-first-create.xlsx'),account='Newest First Test Bank 3448';
  try{
    if(!hadExpenseFile)fs.writeFileSync(expenseFile,'{}');
    const isolated=JSON.parse(fs.readFileSync(expenseFile,'utf8'));isolated.transfers=Array.isArray(isolated.transfers)?isolated.transfers:[];isolated.transfers.push({id:'TR-NEWEST-FIRST-ACCOUNT',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Counter Cash',amount:1,date:'2026-09-30'});isolated.bankReconciliationDrafts={};fs.writeFileSync(expenseFile,JSON.stringify(isolated));
    const workbook=XLSX.utils.book_new(),sheet=XLSX.utils.json_to_sheet([{Date:'2026-10-02',Narration:'Newest transfer',Reference:'NF-50',Debit:50,Credit:'',Balance:850},{Date:'2026-10-01',Narration:'Older transfer',Reference:'NF-100',Debit:100,Credit:'',Balance:900}]);XLSX.utils.book_append_sheet(workbook,sheet,'Statement');XLSX.writeFile(workbook,source);
    const created=await createBankReconciliationDraft({filePath:source,originalName:'newest-first-create.xlsx',account,nature:'SANKI',username:'prashant'});assert.equal(created.success,true,JSON.stringify(created));assert.equal(created.draft.summary.from,'2026-10-01');assert.equal(created.draft.summary.to,'2026-10-02');assert.equal(created.draft.summary.openingBalance,1000);assert.equal(created.draft.summary.closingBalance,850);assert.equal(created.draft.summary.validated,true);
  }finally{if(hadExpenseFile)fs.writeFileSync(expenseFile,backup);else fs.rmSync(expenseFile,{force:true});}
});

test('a second statement upload is blocked until the existing preview has Owner approval and finalization',async()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),hadExpenseFile=fs.existsSync(expenseFile),backup=hadExpenseFile?fs.readFileSync(expenseFile,'utf8'):'{}',source=path.join(tempDir,'bank-statement-drafts','narration-drift-create.xlsx'),account='Narration Drift Upload Bank 3448',prior={date:'2026-10-01',description:'UPI ALICE',reference:'UPI',debit:100,credit:0,balance:900};
  try{
    const stored=JSON.parse(backup);stored.transfers=Array.isArray(stored.transfers)?stored.transfers:[];stored.transfers.push({id:'TR-NARRATION-ACCOUNT',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Counter Cash',amount:1,date:'2026-09-30'});stored.bankReconciliationDrafts={existing:{id:'existing',nature:'SANKI',account,createdAt:'2026-10-01T00:00:00Z',transactions:[prior],resolutions:{},summary:{from:'2026-10-01',to:'2026-10-01',openingBalance:1000,closingBalance:900,totalDebits:100,totalCredits:0,validated:true}}};fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const workbook=XLSX.utils.book_new(),sheet=XLSX.utils.json_to_sheet([{Date:'2026-10-01',Narration:'UPI ALICE LIMITED',Reference:'UPI',Debit:100,Credit:'',Balance:900}]);XLSX.utils.book_append_sheet(workbook,sheet,'Statement');XLSX.writeFile(workbook,source);
    const created=await createBankReconciliationDraft({filePath:source,originalName:'narration-drift-create.xlsx',account,nature:'SANKI',username:'prashant'});assert.equal(created.success,false);assert.equal(created.approvalRequired,true);assert.equal(created.draftId,'existing');assert.match(created.error,/approve and finalize the existing reconciliation/i);
    const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.deepEqual(Object.keys(after.bankReconciliationDrafts),['existing']);assert.equal(fs.existsSync(source),false);
  }finally{if(hadExpenseFile)fs.writeFileSync(expenseFile,backup);else fs.rmSync(expenseFile,{force:true});if(fs.existsSync(source))fs.rmSync(source,{force:true});}
});

test('reviewed statement previews are never merged or renumbered',()=>{
  const account='Prashant Axis 3645',overlap={date:'2026-09-03',description:'Shared overlap',reference:'REF-3',debit:100,credit:0,balance:900},store={bankReconciliationApprovals:{OLD:{id:'OLD',draftId:'BRD-LATE',status:'pending'}},bankReconciliationDrafts:{
    'BRD-EARLY':{id:'BRD-EARLY',nature:'SANKI',account,createdAt:'2026-09-03T10:00:00Z',originalName:'early.pdf',fileHash:'early',transactions:[{date:'2026-08-22',description:'First',reference:'REF-1',debit:50,credit:0,balance:950},overlap],resolutions:{'bank-0':{action:'exclude',reason:'Personal'},'bank-1':{action:'accept_match',appId:'EX-3'}},summary:{from:'2026-08-22',to:'2026-09-03',openingBalance:1000,closingBalance:900,validated:true}},
    'BRD-LATE':{id:'BRD-LATE',nature:'SANKI',account,createdAt:'2026-09-06T10:00:00Z',originalName:'late.pdf',fileHash:'late',transactions:[overlap,{date:'2026-09-04',description:'Next',reference:'REF-4',debit:25,credit:0,balance:875}],resolutions:{'bank-1':{action:'timing_difference',reason:'Recorded next day'}},summary:{from:'2026-09-03',to:'2026-09-06',openingBalance:900,closingBalance:875,validated:true}}
  }};
  const before=JSON.stringify(store),merged=mergeActiveBankReconciliationDrafts(store,account,'SANKI');assert.equal(merged,null);assert.equal(JSON.stringify(store),before);
});

test('unreviewed continuous statement uploads merge only when authoritative endpoints agree',()=>{
  const account='Prashant Axis 3645',overlap={date:'2026-09-03',description:'Shared overlap',reference:'REF-3',debit:100,credit:0,balance:900},store={bankReconciliationDrafts:{
    early:{id:'early',nature:'SANKI',account,createdAt:'2026-09-03T10:00:00Z',transactions:[{date:'2026-08-22',description:'First',reference:'REF-1',debit:50,credit:0,balance:950},overlap],resolutions:{},summary:{from:'2026-08-22',to:'2026-09-03',openingBalance:1050,closingBalance:900,totalDebits:150,totalCredits:0,validated:true}},
    late:{id:'late',nature:'SANKI',account,createdAt:'2026-09-06T10:00:00Z',transactions:[overlap,{date:'2026-09-04',description:'Next',reference:'REF-4',debit:25,credit:0,balance:875}],resolutions:{},summary:{from:'2026-09-03',to:'2026-09-06',openingBalance:1000,closingBalance:875,totalDebits:125,totalCredits:0,validated:true}}
  }};
  const merged=mergeActiveBankReconciliationDrafts(store,account,'SANKI');assert.equal(merged.id,'early');assert.equal(Object.keys(store.bankReconciliationDrafts).length,1);assert.equal(merged.transactions.length,3);assert.equal(merged.summary.openingBalance,1050);assert.equal(merged.summary.closingBalance,875);assert.equal(merged.summary.validated,true);
});

test('a cutoff-damaged draft stays isolated until its retained statement is restored',()=>{
  const account='Axis Recovery Isolation 3448',damaged={id:'BRD-DAMAGED',account,nature:'SANKI',createdAt:'2026-10-06T10:00:00Z',transactions:[{date:'2026-10-02',reference:'LATE',debit:50,credit:0,balance:850}],resolutions:{'bank-0':{action:'exclude',reason:'Reviewed'}},summary:{from:'2026-10-02',to:'2026-10-05',openingBalance:1000,closingBalance:850},originalStatementPeriod:{from:'2026-09-29',to:'2026-10-05'}},later={id:'BRD-LATER',account,nature:'SANKI',createdAt:'2026-10-07T10:00:00Z',transactions:[{date:'2026-10-06',reference:'NEW',debit:25,credit:0,balance:825}],resolutions:{},summary:{from:'2026-10-06',to:'2026-10-06',openingBalance:850,closingBalance:825}},store={bankReconciliationDrafts:{[damaged.id]:damaged,[later.id]:later}};
  const before=JSON.stringify(store.bankReconciliationDrafts),merged=mergeActiveBankReconciliationDrafts(store,account,'SANKI');
  assert.equal(merged,null);assert.equal(JSON.stringify(store.bankReconciliationDrafts),before);
});

test('conflicting declared statement endpoints reject a merge without rewriting bank truth',()=>{
  const account='IndusInd Bank 8181',row={date:'2026-09-24',description:'Period movement',reference:'A',debit:52462.72,credit:53369,balance:906.29},store={bankReconciliationDrafts:{
    first:{id:'first',account,nature:'SANKI',createdAt:'2026-09-24T10:00:00Z',transactions:[row],resolutions:{},summary:{from:'2026-09-01',to:'2026-09-24',openingBalance:.01,closingBalance:906.29,totalDebits:52462.72,totalCredits:53369,validated:true}},
    second:{id:'second',account,nature:'SANKI',createdAt:'2026-09-24T11:00:00Z',transactions:[row],resolutions:{},summary:{from:'2026-09-01',to:'2026-09-24',openingBalance:.01,closingBalance:3973.29,totalDebits:52462.72,totalCredits:53369,validated:true}}
  }};
  const before=JSON.stringify(store),merged=mergeActiveBankReconciliationDrafts(store,account,'SANKI');
  assert.equal(merged,null);assert.equal(JSON.stringify(store),before);
});

test('the combined IndusInd 8181 transfer displays on its bank date',()=>{
  const store={transfers:[{id:'TR-00074',nature:'SANKI',fromAccount:'Prashant Axis 3645',toAccount:'IndusInd Bank 8181',amount:2129,date:'2026-09-24'}],oneTimeMigrations:{},bankDateOverrides:{},auditLog:[],auditSeq:0};
  assert.equal(applyIndus8181TransferDateCorrection(store),true);assert.equal(store.bankDateOverrides['TR-00074'].bankDate,'2026-09-15');assert.equal(store.bankDateOverrides['TR-00074'].originalDate,'2026-09-24');assert.deepEqual(store.bankDateOverrides['TR-00074'].bankReferences,['625882785214','662475617460','625882081951']);assert.equal(store.auditLog.at(-1).action,'BANK_DATE_OVERRIDE_CORRECTED');assert.equal(applyIndus8181TransferDateCorrection(store),false);
});

test('the ₹1,250 IndusInd outflow displays on the three linked bank debits date',()=>{
  const store={transfers:[{id:'TR-SEP15-1250',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'IndusInd Bank 8181',toAccount:'Prashant Axis 3645',amount:1250,date:'2026-09-23'}],oneTimeMigrations:{},bankDateOverrides:{},auditLog:[],auditSeq:0};
  assert.equal(applyIndus8181Sep15DebitDateCorrection(store),true);assert.equal(store.bankDateOverrides['TR-SEP15-1250'].bankDate,'2026-09-15');assert.equal(store.bankDateOverrides['TR-SEP15-1250'].originalDate,'2026-09-23');assert.deepEqual(store.bankDateOverrides['TR-SEP15-1250'].bankReferences,['662476131645','662476130258','662476128609']);assert.equal(store.auditLog.at(-1).action,'BANK_DATE_OVERRIDE_CORRECTED');assert.equal(applyIndus8181Sep15DebitDateCorrection(store),false);
});

test('the ₹2,400 Om K IndusInd outflow displays on the five linked bank debits date',()=>{
  const store={
    transfers:[{id:'TR-SEP15-2400',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'IndusInd Bank 8181',toAccount:'Prashant Axis 3645',amount:2400,date:'2026-09-22'}],
    oneTimeMigrations:{},bankDateOverrides:{},auditLog:[],auditSeq:0
  };
  assert.equal(applyIndus8181Sep15OmDateCorrection(store),true);
  assert.equal(store.bankDateOverrides['TR-SEP15-2400'].bankDate,'2026-09-15');
  assert.equal(store.bankDateOverrides['TR-SEP15-2400'].originalDate,'2026-09-22');
  assert.deepEqual(store.bankDateOverrides['TR-SEP15-2400'].bankReferences,['662484075136','662484073430','662484063719','662484059823','662484042975']);
  assert.equal(store.auditLog.at(-1).action,'BANK_DATE_OVERRIDE_CORRECTED');
  assert.equal(applyIndus8181Sep15OmDateCorrection(store),false);
});

test('the ₹2,900 IndusInd outflow displays on the five linked 16 September bank debits',()=>{
  const store={transfers:[{id:'TR-SEP16-2900',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'IndusInd Bank 8181',toAccount:'Prashant Axis 3645',amount:2900,date:'2026-09-19'}],oneTimeMigrations:{},bankDateOverrides:{},auditLog:[],auditSeq:0};
  assert.equal(applyIndus8181Sep16DebitDateCorrection(store),true);
  assert.equal(store.bankDateOverrides['TR-SEP16-2900'].bankDate,'2026-09-16');
  assert.equal(store.bankDateOverrides['TR-SEP16-2900'].originalDate,'2026-09-19');
  assert.deepEqual(store.bankDateOverrides['TR-SEP16-2900'].bankReferences,['662591394104','662591391729','662591333621','662591330777','662591287581']);
  assert.equal(store.auditLog.at(-1).action,'BANK_DATE_OVERRIDE_CORRECTED');
  assert.equal(applyIndus8181Sep16DebitDateCorrection(store),false);
});

test('the ₹2,000 Sanvi IndusInd outflow displays on the four linked 16 September bank debits',()=>{
  const store={transfers:[{id:'TR-SEP16-2000',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'IndusInd Bank 8181',toAccount:'Prashant Axis 3645',amount:2000,date:'2026-09-19'}],oneTimeMigrations:{},bankDateOverrides:{},auditLog:[],auditSeq:0};
  assert.equal(applyIndus8181Sep16SanviDateCorrection(store),true);
  assert.equal(store.bankDateOverrides['TR-SEP16-2000'].bankDate,'2026-09-16');
  assert.equal(store.bankDateOverrides['TR-SEP16-2000'].originalDate,'2026-09-19');
  assert.deepEqual(store.bankDateOverrides['TR-SEP16-2000'].bankReferences,['662591526414','662591524447','662591522262','662591520307']);
  assert.equal(store.auditLog.at(-1).action,'BANK_DATE_OVERRIDE_CORRECTED');
  assert.equal(applyIndus8181Sep16SanviDateCorrection(store),false);
});

test('the ₹720 personal expense is routed through the IndusInd 8181 ledger',()=>{
  const store={expenses:{'EX-PERSONAL-720':{id:'EX-PERSONAL-720',nature:'PERSONAL',date:'2026-09-19',status:'paid',amount:720,paidAmount:720,paidAlready:true,account:'Personal Cash',payments:[{id:'PAY-001',amount:720,date:'2026-09-19',account:'Personal Cash',personalFunds:true}]}},oneTimeMigrations:{},auditLog:[],auditSeq:0};
  assert.equal(applyIndus8181Sep16PersonalExpenseCorrection(store),true);
  const expense=store.expenses['EX-PERSONAL-720'],payment=expense.payments[0];
  assert.equal(payment.account,'IndusInd Bank 8181');assert.equal(payment.date,'2026-09-16');assert.equal(payment.bankReference,'662595723427');assert.equal(payment.personalFunds,false);assert.equal(payment.crossEntityCompanyPayment,true);assert.equal(expense.fundedBy,'company');
  assert.equal(store.auditLog.at(-1).action,'PERSONAL_EXPENSE_COMPANY_PAYMENT_CORRECTED');assert.equal(applyIndus8181Sep16PersonalExpenseCorrection(store),false);
});

test('the ₹1,350 IndusInd outflow displays on the three linked 18 September bank debits',()=>{
  const store={transfers:[{id:'TR-SEP18-1350',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'IndusInd Bank 8181',toAccount:'Vendor',amount:1350,date:'2026-09-17'}],oneTimeMigrations:{},bankDateOverrides:{},auditLog:[],auditSeq:0};
  assert.equal(applyIndus8181Sep18DebitDateCorrection(store),true);assert.equal(store.bankDateOverrides['TR-SEP18-1350'].bankDate,'2026-09-18');assert.equal(store.bankDateOverrides['TR-SEP18-1350'].originalDate,'2026-09-17');assert.deepEqual(store.bankDateOverrides['TR-SEP18-1350'].bankReferences,['626123634541','626123631757','626123629134']);assert.equal(store.auditLog.at(-1).action,'BANK_DATE_OVERRIDE_CORRECTED');assert.equal(applyIndus8181Sep18DebitDateCorrection(store),false);
});

test('reviewed reconciliation links immediately make bank dates authoritative for every period',()=>{
  const account='IndusInd Bank 8181',store={transfers:[{id:'TR-SINGLE',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Vendor A',amount:700,date:'2026-10-09'},{id:'TR-GROUP',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Vendor B',amount:1200,date:'2026-10-11'}],bankDateOverrides:{},bankReconciliationLinks:{}},draft={id:'BRD-OCT',account,nature:'SANKI',createdBy:'prashant',transactions:[{date:'2026-10-02',debit:700,credit:0,reference:'REF700'},{date:'2026-10-03',debit:500,credit:0,reference:'REF500A'},{date:'2026-10-03',debit:700,credit:0,reference:'REF700B'}],resolutions:{'bank-0':{action:'accept_match',appId:'TR-SINGLE',by:'prashant'},'bank-1':{action:'link_multiple_bank_entries',groupId:'MB-1',bankRowIds:['bank-1','bank-2'],appId:'TR-GROUP',by:'prashant'},'bank-2':{action:'link_multiple_bank_entries',groupId:'MB-1',bankRowIds:['bank-1','bank-2'],appId:'TR-GROUP',by:'prashant'}}};
  assert.equal(applyReviewedBankDates(store,draft),2);assert.equal(store.bankDateOverrides['TR-SINGLE'].bankDate,'2026-10-02');assert.equal(store.bankDateOverrides['TR-GROUP'].bankDate,'2026-10-03');assert.deepEqual(store.bankDateOverrides['TR-GROUP'].bankReferences,['REF500A','REF700B']);assert.equal(store.bankDateOverrides['TR-GROUP'].provisional,true);
});

test('an older pending workspace absorbs an already-finalized later period as locked coverage',()=>{
  const account='Prashant Axis 3645',draft={id:'BRD-OLD',nature:'SANKI',account,transactions:[{date:'2026-09-03',description:'Overlap',reference:'REF-3',debit:100,credit:0,balance:900}],resolutions:{},summary:{from:'2026-08-22',to:'2026-09-03',openingBalance:1000,closingBalance:900,totalDebits:100,totalCredits:0,validated:true}},later={id:'BTX-LATER',date:'2026-09-04',description:'Later finalized row',reference:'REF-4',debit:25,credit:0,balance:875,firstSeenImport:'BST-LATER'},store={bankReconciliationDrafts:{'BRD-OLD':draft},bankStatements:{[account]:{reconciledThrough:'2026-09-06',transactions:{later},imports:[{id:'BST-LATER',from:'2026-09-04',to:'2026-09-06',closingBalance:875,finalizedAt:'2026-09-06T10:00:00Z'}]}}};
  assert.equal(extendPendingDraftThroughFinalizedCoverage(store,draft),true);assert.equal(draft.summary.from,'2026-08-22');assert.equal(draft.summary.to,'2026-09-06');assert.equal(draft.summary.closingBalance,875);assert.equal(draft.transactions.length,2);assert.deepEqual(draft.reconstructedFromFinalized.importIds,['BST-LATER']);
});

test('reviewed pending workspaces are not extended or renumbered',()=>{
  const account='Prashant Axis 3645',draft={id:'BRD-REVIEWED',nature:'SANKI',account,transactions:[{date:'2026-09-03',description:'Reviewed',reference:'REF-3',debit:100,credit:0,balance:900}],resolutions:{'bank-0':{action:'exclude',reason:'Personal'}},summary:{from:'2026-09-03',to:'2026-09-03',openingBalance:1000,closingBalance:900,totalDebits:100,totalCredits:0,validated:true}},store={bankReconciliationDrafts:{[draft.id]:draft},bankStatements:{[account]:{reconciledThrough:'2026-09-04',transactions:{later:{date:'2026-09-04',description:'Later',reference:'REF-4',debit:25,credit:0,balance:875}},imports:[{id:'BST-LATER',from:'2026-09-04',to:'2026-09-04',closingBalance:875}]}}},before=JSON.stringify(draft);
  assert.equal(extendPendingDraftThroughFinalizedCoverage(store,draft),false);assert.equal(JSON.stringify(draft),before);
});

test('account ledger UI displays account and row reconciliation status',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8'),source=fs.readFileSync(path.join(__dirname,'..','modules','expenses.js'),'utf8');assert.match(html,/Reconciled through:/);assert.match(html,/ledgerReconciliationLabel/);assert.match(source,/ledgerReconciliationStatus/);assert.match(source,/✓ Reconciled/);});
test('owner has an audited reconciled-closing correction for Prashant Axis 3645',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8'),source=fs.readFileSync(path.join(__dirname,'..','modules','expenses.js'),'utf8');assert.match(html,/Set reconciled closing balance/);assert.match(html,/openReconciledClosing/);assert.match(html,/setReconciledClosing/);assert.match(source,/Only the Owner can set a reconciled closing balance/);assert.match(source,/RECONCILED_CLOSING_BALANCE_CHANGED/);assert.match(source,/calculatedBalance:before,targetBalance:target/);assert.match(source,/Owner-adjusted after reconciliation/);});
test('initial bank-ledger opening preserves the requested range and starts reconciliation before the ledger',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8'),source=fs.readFileSync(path.join(__dirname,'..','modules','expenses.js'),'utf8');assert.match(html,/function loadAccountWorkspace\(afterReconciliation\)/);assert.match(html,/critical=shouldLoadBank\?loadBankStatement\(\):Promise\.resolve\(\)/);assert.match(html,/loadAccountLedger\(\{preparedContext:context\}\)/);assert.doesNotMatch(html,/d\.lastReconciliation\.from[\s\S]{0,300}return loadAccountLedger/);assert.match(source,/from:book\.lastReconciliation\.from\|\|latest&&latest\.from/);});
test('final reconciliation control stays visible and explains unresolved blockers',()=>{const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/bs_finalize'\)\.style\.display='inline-flex'/);assert.match(html,/Resolve '\+d\.unresolved\+' remaining/);assert.match(html,/Every missing or suggested entry needs a decision/);});

test('Prashant requests Owner approval before final bank reconciliation is posted',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),stored=JSON.parse(fs.readFileSync(expenseFile,'utf8')),account='IndusInd Bank 8181',id='BRD-OWNER-APPROVAL';stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationApprovals={};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,transactions:[],summary:{from:'2099-01-01',to:'2099-01-01',openingBalance:0,closingBalance:0,totalDebits:0,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',createdAt:new Date().toISOString(),createdBy:'prashant'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
  const approvalLayer=router.stack.find(item=>!item.route&&String(item.handle).includes('BANK_RECONCILIATION_FINALIZATION_REQUESTED'));assert.ok(approvalLayer,'Owner-approval middleware exists');
  function runApproval(role,body,downstream){const req={method:'POST',path:'/api/expenses/bank-statements/finalize',body,headers:{'user-agent':'SANKI Test Mobile','x-forwarded-for':'203.0.113.10'},get(name){return this.headers[String(name).toLowerCase()]||'';},ip:'203.0.113.10',user:{username:role==='admin'?'prashant':role+'-user',role,roles:[role]}};let status=200,result,nextCalled=false;const res={status(code){status=code;return this;},json(value){result=value;return this;}};approvalLayer.handle(req,res,()=>{nextCalled=true;if(downstream)res.json(downstream);});return{status,body:result,nextCalled};}
  const requested=runApproval('admin',{draftId:id});assert.equal(requested.status,202);assert.equal(requested.body.approvalPending,true);assert.equal(requested.nextCalled,false);
  let saved=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.ok(saved.bankReconciliationDrafts[id],'requesting approval must not finalize or remove the draft');const approval=Object.values(saved.bankReconciliationApprovals).find(x=>x.draftId===id);assert.equal(approval.status,'pending');
  const blocked=runApproval('owner',{draftId:id});assert.equal(blocked.status,409);assert.equal(blocked.body.approvalRequired,true);assert.equal(blocked.nextCalled,false);
  const approved=runApproval('owner',{draftId:id,approveRequestId:approval.id},{success:true,reconciledThrough:'2099-01-01'});assert.equal(approved.status,200);assert.equal(approved.nextCalled,true);
  saved=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.ok(saved.bankReconciliationDrafts[id],'the middleware leaves final posting to the protected finalize route');assert.equal(saved.bankReconciliationApprovals[approval.id].status,'approved');assert.ok(saved.auditLog.some(x=>x.action==='BANK_RECONCILIATION_FINALIZATION_APPROVED'&&x.subjectId===id));
});

test('Owner approval preserves a new Axis cutoff-date transaction and imports it exactly once',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),backup=fs.readFileSync(expenseFile,'utf8'),stored=JSON.parse(backup),account='Axis Owner Approval Test',id='BRD-OWNER-CUTOFF-LATE',priorImport='BST-OWNER-CUTOFF-PRIOR';
  try{
    stored.transfers=Array.isArray(stored.transfers)?stored.transfers:[];stored.transfers.push({id:'TR-OWNER-CUTOFF-LATE',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Arshpreet Test',amount:10000,date:'2026-10-01',bankReference:'NEW-ARSH',createdAt:'2026-10-01T21:00:00.000Z'},{id:'TR-OWNER-CUTOFF-PRIOR-CASH',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Counter Cash',toAccount:account,amount:23000,date:'2026-10-01',bankReference:'CASH-DEPOSIT',createdAt:'2026-10-01T22:00:00.000Z'});
    stored.adjustments=Array.isArray(stored.adjustments)?stored.adjustments:[];stored.adjustments.push({id:'ADJ-OWNER-CUTOFF-OLD-FEE',nature:'SANKI',account,date:'2026-10-01',amount:-5.9,note:'Axis automatic transfer charge ₹5.90',automaticAxisTransferCharge:true,reconciliationDraft:'BRD-OLDER',bankRowId:'bank-0',createdAt:'2026-10-01T20:35:00.000Z'});
    stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={reconciledThrough:'2026-10-01',transactions:{prior:{id:'BTX-OWNER-CASH',date:'2026-10-01',description:'THIRD PARTY CASH DEP',reference:'CASH-DEPOSIT',debit:0,credit:23000,balance:220000,firstSeenImport:priorImport,lastSeenImport:priorImport}},imports:[{id:priorImport,from:'2026-10-01',to:'2026-10-01',rows:1,reconciliationRows:[{id:'bank-0',linkedRecordIds:['TR-OWNER-CUTOFF-PRIOR-CASH']}]}],lastReconciliation:{through:'2026-10-01',closingBalance:220000,ledgerClosingBalance:220000,balanceDifference:0}};
    stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,createdBy:'prashant',createdAt:'2026-10-06T10:00:00.000Z',transactions:[{date:'2026-10-01',description:'THIRD PARTY CASH DEP',reference:'CASH-DEPOSIT',debit:0,credit:23000,balance:220000},{date:'2026-10-01',description:'IMPS ARSHPREET SINGH ARO',reference:'NEW-ARSH',debit:10005.9,credit:0,balance:209994.1}],summary:{from:'2026-10-01',to:'2026-10-02',openingBalance:197000,closingBalance:209994.1,totalDebits:10005.9,totalCredits:23000,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5'};
    stored.bankReconciliationApprovals={};fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const preview=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'admin',body:{draftId:id,account}});assert.equal(preview.status,200);assert.equal(preview.body.balanceDifference,0);assert.equal(preview.body.rows.find(x=>x.id==='bank-1').app.id,'TR-OWNER-CUTOFF-LATE');
    const requested=invokeThroughRouter('POST','/api/expenses/bank-statements/finalize',{role:'admin',body:{draftId:id}});assert.equal(requested.status,202);const approval=requested.body.approval;
    const approved=invokeThroughRouter('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:id,approveRequestId:approval.id}});assert.equal(approved.status,200,JSON.stringify(approved.body));assert.equal(approved.body.balanceDifference,0);
    const after=JSON.parse(fs.readFileSync(expenseFile,'utf8')),book=after.bankStatements[account],latest=book.imports.at(-1),transactions=Object.values(book.transactions);
    assert.equal(after.bankReconciliationDrafts[id],undefined);assert.equal(after.bankReconciliationApprovals[approval.id].status,'approved');assert.equal(transactions.filter(x=>x.reference==='CASH-DEPOSIT').length,1);assert.equal(transactions.filter(x=>x.reference==='NEW-ARSH').length,1);assert.equal(book.transactions.prior.firstSeenImport,priorImport);
    assert.equal(latest.rows,1);assert.equal(latest.from,'2026-10-01');assert.ok(Array.isArray(latest.reconciliationRows),JSON.stringify(book.imports));assert.equal(latest.reconciliationRows.length,1);assert.equal(latest.reconciliationRows[0].ledger.id,'TR-OWNER-CUTOFF-LATE');assert.equal(book.lastReconciliation.ledgerClosingBalance,209994.1);assert.equal(book.lastReconciliation.closingBalance,209994.1);assert.equal(book.lastReconciliation.balanceDifference,0);
    const fees=after.adjustments.filter(x=>x.reconciliationDraft===id&&x.automaticAxisTransferCharge);assert.equal(fees.length,1);assert.equal(fees[0].amount,-5.9);assert.equal(fees[0].bankRowId,'bank-1');
  }finally{fs.writeFileSync(expenseFile,backup);}
});

test('a genuinely missing historical bank row remains finalizable after a later cutoff',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),backup=fs.readFileSync(expenseFile,'utf8'),stored=JSON.parse(backup),account='Historical Gap Bank Test',id='BRD-HISTORICAL-GAP';
  try{
    stored.openingBalances=stored.openingBalances||{};stored.openingBalances[account]=1000;stored.transfers=Array.isArray(stored.transfers)?stored.transfers:[];stored.transfers.push({id:'TR-HISTORICAL-GAP',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Historical Vendor',amount:100,date:'2026-10-01',bankReference:'HISTORICAL-100'});
    stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={reconciledThrough:'2026-10-05',transactions:{},imports:[],lastReconciliation:{through:'2026-10-05',closingBalance:900,ledgerClosingBalance:900,balanceDifference:0}};
    stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,createdBy:'owner-user',createdAt:'2026-10-07T10:00:00.000Z',transactions:[{date:'2026-10-01',description:'Historical transfer',reference:'HISTORICAL-100',debit:100,credit:0,balance:900}],summary:{from:'2026-10-01',to:'2026-10-01',openingBalance:1000,closingBalance:900,totalDebits:100,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5'};fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const finalized=invokeThroughRouter('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:id}});assert.equal(finalized.status,200,JSON.stringify(finalized.body));
    const after=JSON.parse(fs.readFileSync(expenseFile,'utf8')),book=after.bankStatements[account];assert.equal(Object.values(book.transactions).filter(x=>x.reference==='HISTORICAL-100').length,1);assert.equal(book.imports.at(-1).rows,1);assert.equal(book.imports.at(-1).from,'2026-10-01');assert.equal(book.reconciledThrough,'2026-10-05');
  }finally{fs.writeFileSync(expenseFile,backup);}
});

test('a failed Owner finalization leaves the reviewed draft unchanged',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),backup=fs.readFileSync(expenseFile,'utf8'),stored=JSON.parse(backup),account='Axis Owner Approval Failure Test',id='BRD-OWNER-FAILURE';
  try{
    stored.transfers=Array.isArray(stored.transfers)?stored.transfers:[];stored.transfers.push({id:'TR-OWNER-FAILURE',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Failure Test',amount:100,date:'2026-10-02',bankReference:'FAIL-100',createdAt:'2026-10-02T10:00:00.000Z'});
    stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={reconciledThrough:'2026-10-01',transactions:{},imports:[],lastReconciliation:{through:'2026-10-01',closingBalance:500,ledgerClosingBalance:500,balanceDifference:0}};
    stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,createdBy:'prashant',createdAt:'2026-10-06T10:00:00.000Z',transactions:[{date:'2026-10-02',description:'TRANSFER FAILURE TEST',reference:'FAIL-100',debit:100,credit:0,balance:399}],summary:{from:'2026-10-02',to:'2026-10-02',openingBalance:500,closingBalance:399,totalDebits:100,totalCredits:0,validated:false},resolutions:{},matchingPolicy:'balanced_date_amount_v5'};
    stored.bankReconciliationApprovals={};fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const requested=invokeThroughRouter('POST','/api/expenses/bank-statements/finalize',{role:'admin',body:{draftId:id}});assert.equal(requested.status,202);const beforeApproval=JSON.stringify(JSON.parse(fs.readFileSync(expenseFile,'utf8')).bankReconciliationDrafts[id]);
    const failed=invokeThroughRouter('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:id,approveRequestId:requested.body.approval.id}});assert.equal(failed.status,409);assert.match(failed.body.error,/differs from the bank by ₹1\.00/);
    const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(JSON.stringify(after.bankReconciliationDrafts[id]),beforeApproval);assert.equal(after.bankReconciliationApprovals[requested.body.approval.id].status,'pending');
  }finally{fs.writeFileSync(expenseFile,backup);}
});

test('Owner approval restores and finalizes a legacy draft whose true closing survived startup repair',async()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),hadExpenseFile=fs.existsSync(expenseFile),backup=hadExpenseFile?fs.readFileSync(expenseFile,'utf8'):'',stored=backup?JSON.parse(backup):{},account='Axis Legacy Approval Recovery Test',id='BRD-LEGACY-TRIMMED',source=path.join(tempDir,'bank-statement-drafts','legacy-trimmed.xlsx');
  try{
    const workbook=XLSX.utils.book_new(),sheet=XLSX.utils.json_to_sheet([{Date:'2026-10-01',Narration:'First transfer',Reference:'LEGACY-100',Debit:100,Credit:'',Balance:900},{Date:'2026-10-02',Narration:'Second transfer',Reference:'LEGACY-50',Debit:50,Credit:'',Balance:850}]);XLSX.utils.book_append_sheet(workbook,sheet,'Statement');XLSX.writeFile(workbook,source);
    stored.transfers=Array.isArray(stored.transfers)?stored.transfers:[];stored.transfers.push({id:'TR-LEGACY-100',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Recovery Test A',amount:100,date:'2026-10-01',bankReference:'LEGACY-100',createdAt:'2026-10-06T10:00:10.000Z',bankReconciliationEvidence:{draftId:id,rowId:'bank-0',reference:'LEGACY-100',description:'First transfer'}},{id:'TR-LEGACY-50',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Recovery Test B',amount:50,date:'2026-10-02',bankReference:'LEGACY-50',createdAt:'2026-10-06T10:00:20.000Z',bankReconciliationEvidence:{draftId:id,rowId:'bank-1',reference:'LEGACY-50',description:'Second transfer'}});
    stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={reconciledThrough:'2026-09-30',transactions:{},imports:[],lastReconciliation:{through:'2026-09-30',closingBalance:1000,ledgerClosingBalance:1000,balanceDifference:0}};
    stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,createdBy:'prashant',createdAt:'2026-10-06T10:00:00.000Z',temporaryFile:source,originalName:'legacy-trimmed.xlsx',fileHash:crypto.createHash('sha256').update(fs.readFileSync(source)).digest('hex'),transactions:[{date:'2026-10-02',description:'Second transfer',reference:'LEGACY-50',debit:50,credit:0,balance:850}],summary:{from:'2026-10-02',to:'2026-10-02',openingBalance:1000,closingBalance:950,reportedClosingBalance:850,closingBalanceCorrectedFromMergedRows:true,totalDebits:50,totalCredits:0,validated:true},originalStatementPeriod:{from:'2026-10-01',to:'2026-10-02'},resolutions:{},matchingPolicy:'balanced_date_amount_v5'};
    stored.bankReconciliationApprovals={'BRA-LEGACY-TRIMMED':{id:'BRA-LEGACY-TRIMMED',draftId:id,nature:'SANKI',account,from:'2026-10-01',to:'2026-10-02',status:'pending',requestedBy:'prashant',requestedAt:'2026-10-06T10:01:00.000Z'}};fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const requested=await invokeThroughRouterAsync('POST','/api/expenses/bank-statements/finalize',{role:'admin',body:{draftId:id}});assert.equal(requested.status,202,JSON.stringify(requested.body));
    const repaired=JSON.parse(fs.readFileSync(expenseFile,'utf8')).bankReconciliationDrafts[id];assert.equal(repaired.transactions.length,2);assert.equal(repaired.summary.totalDebits,150);assert.equal(repaired.summary.closingBalance,850);assert.equal(repaired.summary.reportedClosingBalance,undefined);assert.equal(repaired.summary.closingBalanceCorrectedFromMergedRows,undefined);assert.equal(repaired.originalStatementPeriod,undefined);assert.equal(repaired.approvalTrimRecovery.restored.rows,2);
    const approved=await invokeThroughRouterAsync('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:id,approveRequestId:requested.body.approval.id}});assert.equal(approved.status,200,JSON.stringify(approved.body));assert.equal(approved.body.balanceDifference,0);
    const after=JSON.parse(fs.readFileSync(expenseFile,'utf8')),book=after.bankStatements[account];assert.equal(Object.values(book.transactions).length,2);assert.equal(book.lastReconciliation.closingBalance,850);assert.equal(book.lastReconciliation.ledgerClosingBalance,850);
  }finally{if(hadExpenseFile)fs.writeFileSync(expenseFile,backup);else fs.rmSync(expenseFile,{force:true});}
});

test('a direct Owner retry can restore a simple damaged draft without an approval timestamp',async()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),hadExpenseFile=fs.existsSync(expenseFile),backup=hadExpenseFile?fs.readFileSync(expenseFile,'utf8'):'',stored=backup?JSON.parse(backup):{},account='Axis Direct Owner Recovery 3448',id='BRD-DIRECT-OWNER',source=path.join(tempDir,'bank-statement-drafts','legacy-direct-owner.xlsx');
  try{
    const workbook=XLSX.utils.book_new(),sheet=XLSX.utils.json_to_sheet([{Date:'2026-10-01',Narration:'Direct first',Reference:'DIRECT-100',Debit:100,Credit:'',Balance:900},{Date:'2026-10-02',Narration:'Direct second',Reference:'DIRECT-50',Debit:50,Credit:'',Balance:850}]);XLSX.utils.book_append_sheet(workbook,sheet,'Statement');XLSX.writeFile(workbook,source);
    stored.transfers=Array.isArray(stored.transfers)?stored.transfers:[];stored.transfers.push({id:'TR-DIRECT-100',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Direct Test A',amount:100,date:'2026-10-01',bankReference:'DIRECT-100'},{id:'TR-DIRECT-50',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Direct Test B',amount:50,date:'2026-10-02',bankReference:'DIRECT-50'});
    stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={reconciledThrough:'2026-09-30',transactions:{},imports:[],lastReconciliation:{through:'2026-09-30',closingBalance:1000,ledgerClosingBalance:1000,balanceDifference:0}};stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,createdBy:'owner-user',createdAt:'2026-10-06T10:00:00.000Z',temporaryFile:source,originalName:'legacy-direct-owner.xlsx',fileHash:crypto.createHash('sha256').update(fs.readFileSync(source)).digest('hex'),transactions:[{date:'2026-10-02',description:'Direct second',reference:'DIRECT-50',debit:50,credit:0,balance:850}],summary:{from:'2026-10-02',to:'2026-10-02',openingBalance:1000,closingBalance:850,totalDebits:50,totalCredits:0,validated:true},originalStatementPeriod:{from:'2026-10-01',to:'2026-10-02'},resolutions:{},matchingPolicy:'balanced_date_amount_v5'};stored.bankReconciliationApprovals={};fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const approved=await invokeThroughRouterAsync('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:id}});assert.equal(approved.status,200,JSON.stringify(approved.body));assert.equal(approved.body.balanceDifference,0);const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(after.bankReconciliationDrafts[id],undefined);assert.equal(after.bankStatements[account].lastReconciliation.closingBalance,850);
  }finally{if(hadExpenseFile)fs.writeFileSync(expenseFile,backup);else fs.rmSync(expenseFile,{force:true});}
});

test('legacy recovery derives a sheet opening and uses chronological bounds for newest-first rows',async()=>{
  const source=path.join(tempDir,'bank-statement-drafts','legacy-newest-first.xlsx'),workbook=XLSX.utils.book_new(),sheet=XLSX.utils.json_to_sheet([
    {Date:'2026-10-02',Narration:'Newest transfer',Reference:'NEWEST-50',Debit:50,Credit:'',Balance:850},
    {Date:'2026-10-01',Narration:'Older transfer',Reference:'OLDER-100',Debit:100,Credit:'',Balance:900}
  ]);XLSX.utils.book_append_sheet(workbook,sheet,'Statement');XLSX.writeFile(workbook,source);
  const draft={id:'BRD-NEWEST-FIRST',nature:'SANKI',account:'Axis Newest First 3448',temporaryFile:source,originalName:'legacy-newest-first.xlsx',fileHash:crypto.createHash('sha256').update(fs.readFileSync(source)).digest('hex'),transactions:[{date:'2026-10-02',description:'Newest transfer',reference:'NEWEST-50',debit:50,credit:0,balance:850}],summary:{from:'2026-10-02',to:'2026-10-02',openingBalance:null,closingBalance:900,totalDebits:50,totalCredits:0,validated:true},originalStatementPeriod:{from:'2026-10-01',to:'2026-10-02'},resolutions:{}};
  assert.equal(await restoreApprovalTrimmedDraft(draft),true);assert.deepEqual(draft.transactions.map(row=>row.date),['2026-10-02','2026-10-01']);assert.equal(draft.summary.from,'2026-10-01');assert.equal(draft.summary.to,'2026-10-02');assert.equal(draft.summary.openingBalance,1000);assert.equal(draft.summary.closingBalance,850);assert.equal(draft.summary.totalDebits,150);
});

test('legacy recovery rejects unbounded post-trim mutations and alternate timestamp fields',async()=>{
  const base={id:'BRD-RECOVERY-MUTATION-GUARD',nature:'SANKI',account:'Axis Mutation Guard 3448',transactions:[{date:'2026-10-02',reference:'LATE',debit:50,credit:0,balance:850}],summary:{from:'2026-10-02',to:'2026-10-02',openingBalance:1000,closingBalance:850},originalStatementPeriod:{from:'2026-10-01',to:'2026-10-02'},resolutions:{}};
  const merged={...base,mergedAt:'2026-10-06T10:02:00.000Z'},mergedBefore=JSON.stringify(merged);assert.equal(await restoreApprovalTrimmedDraft(merged),false);assert.equal(JSON.stringify(merged),mergedBefore);
  const migrated={...base,matchingExclusions:{'bank-0':{reason:'Startup repair',appliedAt:'2026-10-06T10:02:00.000Z'}}},migratedBefore=JSON.stringify(migrated);assert.equal(await restoreApprovalTrimmedDraft(migrated,{trimmedAt:'2026-10-06T10:01:00.000Z'}),false);assert.equal(JSON.stringify(migrated),migratedBefore);
});

test('legacy recovery preserves mixed cutoff row namespaces for same-day Axis decisions',async()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),hadExpenseFile=fs.existsSync(expenseFile),backup=hadExpenseFile?fs.readFileSync(expenseFile,'utf8'):'',stored=backup?JSON.parse(backup):{},account='Axis Same Day Recovery 4321',id='BRD-LEGACY-SAME-DAY',source=path.join(tempDir,'bank-statement-drafts','legacy-same-day.xlsx');
  try{
    const workbook=XLSX.utils.book_new(),sheet=XLSX.utils.json_to_sheet([
      {Date:'2026-10-01',Narration:'Earlier transfer',Reference:'EARLY-100',Debit:100,Credit:'',Balance:900},
      {Date:'2026-10-02',Narration:'Zulu transfer',Reference:'SAME-Z',Debit:60,Credit:'',Balance:840},
      {Date:'2026-10-02',Narration:'Alpha transfer',Reference:'SAME-A',Debit:40,Credit:'',Balance:800},
      {Date:'2026-10-02',Narration:'Beta personal transaction',Reference:'SAME-B',Debit:30,Credit:'',Balance:770}
    ]);XLSX.utils.book_append_sheet(workbook,sheet,'Statement');XLSX.writeFile(workbook,source);
    stored.transfers=Array.isArray(stored.transfers)?stored.transfers:[];stored.transfers.push(
      {id:'TR-SAME-EARLY',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Earlier Test',amount:100,date:'2026-10-01',bankReference:'EARLY-100'},
      {id:'TR-SAME-COMBINED',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Combined Same-day Test',amount:100,date:'2026-10-02',bankReference:'SAME-COMBINED'}
    );
    stored.bankStatements=stored.bankStatements||{};stored.bankStatements[account]={reconciledThrough:'2026-09-30',transactions:{},imports:[],lastReconciliation:{through:'2026-09-30',closingBalance:1000,ledgerClosingBalance:1000,balanceDifference:0}};
    // This mirrors the actual old cutoff transform: only top-level resolution
    // keys were shifted. Nested grouped IDs and matching-exclusion keys stayed
    // in the original full-statement row namespace.
    const grouped={action:'link_multiple_bank_entries',groupId:'MB-SAME-DAY',primaryRowId:'bank-1',bankRowIds:['bank-1','bank-2'],bankReferences:[{rowId:'bank-1',reference:'SAME-Z'},{rowId:'bank-2',reference:'SAME-A'}],appId:'TR-SAME-COMBINED',reason:'Two same-day bank rows make one ledger transfer',at:'2026-10-06T10:00:30.000Z'};
    stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,createdBy:'prashant',createdAt:'2026-10-06T10:00:00.000Z',temporaryFile:source,originalName:'legacy-same-day.xlsx',fileHash:crypto.createHash('sha256').update(fs.readFileSync(source)).digest('hex'),transactions:[{date:'2026-10-02',description:'Zulu transfer',reference:'SAME-Z',debit:60,credit:0,balance:840},{date:'2026-10-02',description:'Alpha transfer',reference:'SAME-A',debit:40,credit:0,balance:800},{date:'2026-10-02',description:'Beta personal transaction',reference:'SAME-B',debit:30,credit:0,balance:770}],summary:{from:'2026-10-02',to:'2026-10-02',openingBalance:1000,closingBalance:770,totalDebits:130,totalCredits:0,validated:true},originalStatementPeriod:{from:'2026-10-01',to:'2026-10-02'},resolutions:{'bank-0':{...grouped},'bank-1':{...grouped},'bank-2':{action:'exclude',reason:'Personal transaction'}},matchingExclusions:{'bank-3':{appId:'TR-STALE-SUGGESTION',reason:'Known wrong suggestion'}},decisionAudit:[{action:'unmatch_suggestion',rowId:'bank-3',appId:'TR-STALE-SUGGESTION',previous:{...grouped}}],matchingPolicy:'balanced_date_amount_v5'};
    stored.bankReconciliationLinks=stored.bankReconciliationLinks||{};stored.bankReconciliationLinks['TR-SAME-COMBINED']={type:'multiple_bank_entries',reconciliationDraft:id,provisional:true,bankTransactions:[{bankRowId:'bank-1',date:'2026-10-02',reference:'SAME-A',description:'Alpha transfer',debit:40,credit:0},{bankRowId:'bank-2',date:'2026-10-02',reference:'SAME-B',description:'Beta personal transaction',debit:30,credit:0}]};stored.bankDateOverrides=stored.bankDateOverrides||{};stored.bankDateOverrides['TR-SAME-COMBINED']={bankDate:'2026-10-02',bankReferences:['SAME-A','SAME-B'],reconciliationDraft:id,provisional:true,at:'2026-10-06T10:02:00.000Z'};
    stored.bankReconciliationApprovals={'BRA-LEGACY-SAME-DAY':{id:'BRA-LEGACY-SAME-DAY',draftId:id,nature:'SANKI',account,from:'2026-10-01',to:'2026-10-02',status:'pending',requestedBy:'prashant',requestedAt:'2026-10-06T10:01:00.000Z'}};fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const requested=await invokeThroughRouterAsync('POST','/api/expenses/bank-statements/finalize',{role:'admin',body:{draftId:id}});assert.equal(requested.status,202,JSON.stringify(requested.body));
    const repairedStore=JSON.parse(fs.readFileSync(expenseFile,'utf8')),repaired=repairedStore.bankReconciliationDrafts[id],zulu=repaired.resolutions['bank-1'],alpha=repaired.resolutions['bank-2'];assert.deepEqual(repaired.transactions.map(x=>x.reference),['EARLY-100','SAME-Z','SAME-A','SAME-B']);assert.equal(repaired.resolutions['bank-3'].action,'exclude');assert.equal(alpha.appId,'TR-SAME-COMBINED');assert.equal(zulu.appId,'TR-SAME-COMBINED');assert.equal(alpha.primaryRowId,'bank-1');assert.equal(zulu.primaryRowId,'bank-1');assert.deepEqual(alpha.bankRowIds,['bank-1','bank-2']);assert.deepEqual(zulu.bankReferences.map(x=>x.rowId),['bank-1','bank-2']);assert.deepEqual(repaired.matchingExclusions,{'bank-3':{appId:'TR-STALE-SUGGESTION',reason:'Known wrong suggestion'}});assert.equal(repaired.decisionAudit[0].rowId,'bank-3');assert.equal(repaired.decisionAudit[0].previous.primaryRowId,'bank-1');assert.deepEqual(repairedStore.bankReconciliationLinks['TR-SAME-COMBINED'].bankTransactions.map(x=>x.reference),['SAME-Z','SAME-A']);assert.equal(repaired.resolutions['bank-0'],undefined);
    const approved=await invokeThroughRouterAsync('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:id,approveRequestId:requested.body.approval.id}});assert.equal(approved.status,200,JSON.stringify(approved.body));assert.equal(approved.body.balanceDifference,0);
    const after=JSON.parse(fs.readFileSync(expenseFile,'utf8')),book=after.bankStatements[account],link=after.bankReconciliationLinks['TR-SAME-COMBINED'];assert.equal(book.lastReconciliation.closingBalance,770);assert.deepEqual(link.bankTransactions.map(x=>x.reference),['SAME-Z','SAME-A']);assert.deepEqual(link.bankTransactions.map(x=>x.bankRowId),['bank-1','bank-2']);
  }finally{if(hadExpenseFile)fs.writeFileSync(expenseFile,backup);else fs.rmSync(expenseFile,{force:true});}
});

test('a late approval cannot make post-trim grouped row IDs look safe to recover',async()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),hadExpenseFile=fs.existsSync(expenseFile),backup=hadExpenseFile?fs.readFileSync(expenseFile,'utf8'):'',stored=backup?JSON.parse(backup):{},account='Axis Late Approval Guard 4433',id='BRD-LATE-APPROVAL-GUARD',source=path.join(tempDir,'bank-statement-drafts','legacy-late-approval.xlsx');
  try{
    const workbook=XLSX.utils.book_new(),sheet=XLSX.utils.json_to_sheet([
      {Date:'2026-10-01',Narration:'Early row',Reference:'EARLY',Debit:100,Credit:'',Balance:900},
      {Date:'2026-10-02',Narration:'Grouped A',Reference:'GROUP-A',Debit:60,Credit:'',Balance:840},
      {Date:'2026-10-02',Narration:'Grouped B',Reference:'GROUP-B',Debit:40,Credit:'',Balance:800}
    ]);XLSX.utils.book_append_sheet(workbook,sheet,'Statement');XLSX.writeFile(workbook,source);
    const grouped={action:'link_multiple_bank_entries',primaryRowId:'bank-0',bankRowIds:['bank-0','bank-1'],bankReferences:[{rowId:'bank-0',reference:'GROUP-A'},{rowId:'bank-1',reference:'GROUP-B'}],appId:'TR-LATE-GROUP',reason:'Decision made after the old trim',at:'2026-10-06T10:02:00.000Z'};
    stored.transfers=Array.isArray(stored.transfers)?stored.transfers:[];stored.transfers.push({id:'TR-LATE-GROUP',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Late Approval Test',amount:100,date:'2026-10-02',bankReference:'LATE-GROUP'});
    stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,createdBy:'prashant',createdAt:'2026-10-06T10:00:00.000Z',temporaryFile:source,originalName:'legacy-late-approval.xlsx',fileHash:crypto.createHash('sha256').update(fs.readFileSync(source)).digest('hex'),transactions:[{date:'2026-10-02',description:'Grouped A',reference:'GROUP-A',debit:60,credit:0,balance:840},{date:'2026-10-02',description:'Grouped B',reference:'GROUP-B',debit:40,credit:0,balance:800}],summary:{from:'2026-10-02',to:'2026-10-02',openingBalance:1000,closingBalance:800,totalDebits:100,totalCredits:0,validated:true},originalStatementPeriod:{from:'2026-10-01',to:'2026-10-02'},resolutions:{'bank-0':{...grouped},'bank-1':{...grouped}},matchingPolicy:'balanced_date_amount_v5'};
    stored.bankReconciliationApprovals={'BRA-LATE-APPROVAL':{id:'BRA-LATE-APPROVAL',draftId:id,nature:'SANKI',account,from:'2026-10-02',to:'2026-10-02',status:'pending',requestedBy:'prashant',requestedAt:'2026-10-06T10:03:00.000Z'}};fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const beforeStore=JSON.parse(fs.readFileSync(expenseFile,'utf8')),before=JSON.stringify({draft:beforeStore.bankReconciliationDrafts[id],approval:beforeStore.bankReconciliationApprovals['BRA-LATE-APPROVAL']}),approved=await invokeThroughRouterAsync('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:id,approveRequestId:'BRA-LATE-APPROVAL'}});assert.equal(approved.status,409);assert.match(approved.body.error,/could not be restored safely/);const afterStore=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(JSON.stringify({draft:afterStore.bankReconciliationDrafts[id],approval:afterStore.bankReconciliationApprovals['BRA-LATE-APPROVAL']}),before,'unsafe recovery must leave both the draft and late approval byte-identical');
  }finally{if(hadExpenseFile)fs.writeFileSync(expenseFile,backup);else fs.rmSync(expenseFile,{force:true});}
});

test('legacy recovery rejects a preserved closing that does not match the recovered statement arithmetic',async()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),hadExpenseFile=fs.existsSync(expenseFile),backup=hadExpenseFile?fs.readFileSync(expenseFile,'utf8'):'',stored=backup?JSON.parse(backup):{},account='Axis Legacy Closing Guard 4322',id='BRD-LEGACY-BAD-CLOSING',source=path.join(tempDir,'bank-statement-drafts','legacy-bad-closing.xlsx');
  try{
    const workbook=XLSX.utils.book_new(),sheet=XLSX.utils.json_to_sheet([{Date:'2026-10-01',Narration:'First transfer',Reference:'GUARD-100',Debit:100,Credit:'',Balance:900},{Date:'2026-10-02',Narration:'Second transfer',Reference:'GUARD-50',Debit:50,Credit:'',Balance:850}]);XLSX.utils.book_append_sheet(workbook,sheet,'Statement');XLSX.writeFile(workbook,source);
    stored.transfers=Array.isArray(stored.transfers)?stored.transfers:[];stored.transfers.push({id:'TR-GUARD-50',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Closing Guard Test',amount:50,date:'2026-10-02',bankReference:'GUARD-50'});
    stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,createdBy:'prashant',createdAt:'2026-10-06T10:00:00.000Z',temporaryFile:source,originalName:'legacy-bad-closing.xlsx',fileHash:crypto.createHash('sha256').update(fs.readFileSync(source)).digest('hex'),transactions:[{date:'2026-10-02',description:'Second transfer',reference:'GUARD-50',debit:50,credit:0,balance:850}],summary:{from:'2026-10-02',to:'2026-10-02',openingBalance:1000,closingBalance:950,reportedClosingBalance:851,closingBalanceCorrectedFromMergedRows:true,totalDebits:50,totalCredits:0,validated:true},originalStatementPeriod:{from:'2026-10-01',to:'2026-10-02'},resolutions:{},matchingPolicy:'balanced_date_amount_v5'};stored.bankReconciliationApprovals={'BRA-LEGACY-BAD-CLOSING':{id:'BRA-LEGACY-BAD-CLOSING',draftId:id,nature:'SANKI',account,from:'2026-10-01',to:'2026-10-02',status:'pending',requestedBy:'prashant',requestedAt:'2026-10-06T10:01:00.000Z'}};fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const locked=await invokeThroughRouterAsync('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:'bank-0',action:'exclude',reason:'Must not mutate a damaged draft'}});assert.equal(locked.status,409);assert.match(locked.body.error,/locked while its retained original statement is being restored/);
    const before=JSON.stringify(JSON.parse(fs.readFileSync(expenseFile,'utf8')).bankReconciliationDrafts[id]),requested=await invokeThroughRouterAsync('POST','/api/expenses/bank-statements/finalize',{role:'admin',body:{draftId:id}});assert.equal(requested.status,409,JSON.stringify(requested.body));assert.match(requested.body.error,/could not be restored safely/);
    const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(JSON.stringify(after.bankReconciliationDrafts[id]),before);assert.equal(Object.keys(after.bankReconciliationApprovals||{}).length,1);assert.equal(after.bankReconciliationApprovals['BRA-LEGACY-BAD-CLOSING'].status,'pending');
  }finally{if(hadExpenseFile)fs.writeFileSync(expenseFile,backup);else fs.rmSync(expenseFile,{force:true});}
});

test('discarding an unrecoverable draft removes every provisional artifact and pending approval',async()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),hadExpenseFile=fs.existsSync(expenseFile),backup=hadExpenseFile?fs.readFileSync(expenseFile,'utf8'):'',stored=backup?JSON.parse(backup):{},account='Axis Discard Recovery 4554',id='BRD-DISCARD-RECOVERY',sourceA=path.join(tempDir,'bank-statement-drafts','discard-a.xlsx'),sourceB=path.join(tempDir,'bank-statement-drafts','discard-b.xlsx');
  try{
    fs.writeFileSync(sourceA,'retained-a');fs.writeFileSync(sourceB,'retained-b');stored.transfers=Array.isArray(stored.transfers)?stored.transfers:[];stored.transfers.push({id:'TR-DISCARD-ACCOUNT',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Discard Test',amount:1,date:'2026-10-02'});stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,temporaryFile:sourceA,sourceStatements:[{temporaryFile:sourceA},{temporaryFile:sourceB}],transactions:[],summary:{from:'2026-10-01',to:'2026-10-02'},originalStatementPeriod:{from:'2026-10-01',to:'2026-10-02'},resolutions:{}};stored.bankDateOverrides=Object.assign({},stored.bankDateOverrides,{'TR-DISCARD-ACCOUNT':{reconciliationDraft:id,provisional:true},KEEP:{reconciliationDraft:'OTHER',provisional:true}});stored.bankReconciliationLinks=Object.assign({},stored.bankReconciliationLinks,{'TR-DISCARD-ACCOUNT':{reconciliationDraft:id,provisional:true},KEEP:{reconciliationDraft:'OTHER',provisional:true}});stored.paytmSettlements=Array.isArray(stored.paytmSettlements)?stored.paytmSettlements:[];stored.paytmSettlements.push({id:'PTM-DISCARD',reconciliationDraft:id,provisional:true},{id:'PTM-KEEP',reconciliationDraft:'OTHER',provisional:true});stored.bankReconciliationApprovals=Object.assign({},stored.bankReconciliationApprovals,{PENDING:{id:'PENDING',draftId:id,status:'pending'},HISTORY:{id:'HISTORY',draftId:id,status:'approved'}});fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const discarded=await invokeThroughRouterAsync('POST','/api/expenses/bank-statements/discard-draft',{role:'owner',body:{draftId:id,reason:'Original statement must be uploaded again'}});assert.equal(discarded.status,200,JSON.stringify(discarded.body));const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(after.bankReconciliationDrafts[id],undefined);assert.equal(after.bankDateOverrides['TR-DISCARD-ACCOUNT'],undefined);assert.ok(after.bankDateOverrides.KEEP);assert.equal(after.bankReconciliationLinks['TR-DISCARD-ACCOUNT'],undefined);assert.ok(after.bankReconciliationLinks.KEEP);assert.equal(after.paytmSettlements.some(row=>row.id==='PTM-DISCARD'),false);assert.equal(after.paytmSettlements.some(row=>row.id==='PTM-KEEP'),true);assert.equal(after.bankReconciliationApprovals.PENDING,undefined);assert.equal(after.bankReconciliationApprovals.HISTORY.status,'approved');assert.equal(fs.existsSync(sourceA),false);assert.equal(fs.existsSync(sourceB),false);
  }finally{if(hadExpenseFile)fs.writeFileSync(expenseFile,backup);else fs.rmSync(expenseFile,{force:true});}
});

test('legacy recovery rejects deleted, rerouted, and incomplete linked ledger targets',async()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),hadExpenseFile=fs.existsSync(expenseFile),backup=hadExpenseFile?fs.readFileSync(expenseFile,'utf8'):'',baseline=backup?JSON.parse(backup):{},createdSources=[];
  try{
    for(const scenario of ['deleted-link','rerouted-transfer','missing-expense-payment']){
      const stored=JSON.parse(JSON.stringify(baseline)),suffix=scenario.toUpperCase().replace(/[^A-Z]/g,''),account='Axis Bank 3448',id='BRD-RECOVERY-TARGET-'+suffix,approvalId='BRA-RECOVERY-TARGET-'+suffix,source=path.join(tempDir,'bank-statement-drafts','recovery-target-'+scenario+'.xlsx'),reference='TARGET-'+suffix;
      stored.openingBalances=stored.openingBalances||{};stored.openingBalances[account]=1000;
      stored.bankReconciliationDrafts={};
      createdSources.push(source);const workbook=XLSX.utils.book_new(),sheet=XLSX.utils.json_to_sheet([{Date:'2026-10-01',Narration:'Earlier row',Reference:'EARLY-'+suffix,Debit:100,Credit:'',Balance:900},{Date:'2026-10-02',Narration:'Target row',Reference:reference,Debit:50,Credit:'',Balance:850}]);XLSX.utils.book_append_sheet(workbook,sheet,'Statement');XLSX.writeFile(workbook,source);
      let resolution;
      if(scenario==='deleted-link')resolution={action:'link_existing',appId:'TR-DELETED-'+suffix,reason:'Linked before approval',at:'2026-10-06T10:00:30.000Z'};
      if(scenario==='rerouted-transfer'){
        const transferId='TR-REROUTED-'+suffix;resolution={action:'create_transfer',appId:transferId,transferId,reason:'Created before approval',at:'2026-10-06T10:00:30.000Z'};stored.transfers=Array.isArray(stored.transfers)?stored.transfers:[];stored.transfers.push({id:transferId,nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Unrelated Source',toAccount:'Unrelated Destination',amount:50,date:'2026-10-02',createdAt:'2026-10-06T10:00:30.000Z',bankReconciliationEvidence:{draftId:id,rowId:'bank-1',reference,description:'Target row'}});
      }
      if(scenario==='missing-expense-payment'){
        const expenseId='EX-MISSING-'+suffix;resolution={action:'create_expense',appId:expenseId+'/PAY-001',expenseId,reason:'Created before approval',at:'2026-10-06T10:00:30.000Z'};stored.expenses=stored.expenses||{};stored.expenses[expenseId]={id:expenseId,nature:'SANKI',account,date:'2026-10-02',amount:50,status:'paid',payments:[],createdAt:'2026-10-06T10:00:30.000Z',reconciliationSource:{draftId:id,rowId:'bank-1',bankReference:reference,bankDescription:'Target row'}};
      }
      stored.bankReconciliationDrafts=stored.bankReconciliationDrafts||{};stored.bankReconciliationDrafts[id]={id,nature:'SANKI',account,createdBy:'prashant',createdAt:'2026-10-06T10:00:00.000Z',temporaryFile:source,originalName:path.basename(source),fileHash:crypto.createHash('sha256').update(fs.readFileSync(source)).digest('hex'),transactions:[{date:'2026-10-02',description:'Target row',reference,debit:50,credit:0,balance:850}],summary:{from:'2026-10-02',to:'2026-10-02',openingBalance:1000,closingBalance:850,totalDebits:50,totalCredits:0,validated:true},originalStatementPeriod:{from:'2026-10-01',to:'2026-10-02'},resolutions:{'bank-0':resolution},matchingPolicy:'balanced_date_amount_v5'};
      stored.bankReconciliationApprovals={[approvalId]:{id:approvalId,draftId:id,nature:'SANKI',account,from:'2026-10-01',to:'2026-10-02',status:'pending',requestedBy:'prashant',requestedAt:'2026-10-06T10:01:00.000Z'}};fs.writeFileSync(expenseFile,JSON.stringify(stored));
      const before=JSON.stringify({draft:stored.bankReconciliationDrafts[id],approval:stored.bankReconciliationApprovals[approvalId]}),result=await invokeThroughRouterAsync('POST','/api/expenses/bank-statements/finalize',{role:'owner',body:{draftId:id,approveRequestId:approvalId}});assert.equal(result.status,409,scenario+' '+JSON.stringify(result.body));assert.match(result.body.error,/linked ledger records no longer match/);const after=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(JSON.stringify({draft:after.bankReconciliationDrafts[id],approval:after.bankReconciliationApprovals[approvalId]}),before,scenario+' must leave the draft and approval byte-identical');
    }
  }finally{if(hadExpenseFile)fs.writeFileSync(expenseFile,backup);else fs.rmSync(expenseFile,{force:true});createdSources.forEach(source=>fs.rmSync(source,{force:true}));}
});

test('approval recovery rejects missing or changed Paytm settlement component targets',()=>{
  const ordersFile=path.join(tempDir,'orders.json'),ordersBefore=fs.existsSync(ordersFile)?fs.readFileSync(ordersFile,'utf8'):null,account='Axis Bank 3448',transfer={id:'TR-PAYTM-RECOVERY',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Counter Cash',toAccount:account,amount:50,date:'2026-10-01'},resolution={action:'paytm_settlement',grossAmount:100,chargeAmount:5,paytmChargeAmount:5,hiddenChargeAmount:0,orderIds:['9001'],transferIds:[transfer.id],otherReceipts:[{label:'Other Paytm receipt',amount:10}],linkedTransferAmount:50,at:'2026-10-06T10:00:30.000Z'},draft={id:'BRD-PAYTM-TARGET-GUARD',nature:'SANKI',account,transactions:[{date:'2026-10-01',description:'Paytm settlement',reference:'PAYTM-GUARD',debit:0,credit:95,balance:1095}],resolutions:{'bank-0':resolution}},base={transfers:[transfer],expenses:{},receipts:[],adjustments:[],vendorAdvances:[],vendorOpeningPayables:[],bankTruthMovements:[],bankReconciliationLinks:{},bankDateOverrides:{},paytmSettlements:[]};
  try{
    fs.writeFileSync(ordersFile,JSON.stringify({orders:{sale:{id:'sale-paytm-recovery',name:'#9001',orderNumber:'9001',createdAt:'2026-10-01T10:00:00Z',processedAt:'2026-10-01T10:00:00Z',financialStatus:'paid',paymentGateways:['Paytm'],total:40,refundAmount:0}}}));
    assert.equal(validateApprovalTrimmedDraftExternalRows(structuredClone(base),structuredClone(draft),'2026-10-06T10:01:00.000Z'),true);
    const deleted=structuredClone(base);deleted.transfers=[];assert.equal(validateApprovalTrimmedDraftExternalRows(deleted,structuredClone(draft),'2026-10-06T10:01:00.000Z'),false,'a deleted reviewed transfer must block recovery');
    const rerouted=structuredClone(base);rerouted.transfers[0].toAccount='Unrelated Account';assert.equal(validateApprovalTrimmedDraftExternalRows(rerouted,structuredClone(draft),'2026-10-06T10:01:00.000Z'),false,'a rerouted reviewed transfer must block recovery');
    fs.writeFileSync(ordersFile,JSON.stringify({orders:{sale:{id:'sale-paytm-recovery',name:'#9001',orderNumber:'9001',createdAt:'2026-10-01T10:00:00Z',processedAt:'2026-10-01T10:00:00Z',financialStatus:'paid',paymentGateways:['Paytm'],total:41,refundAmount:0}}}));assert.equal(validateApprovalTrimmedDraftExternalRows(structuredClone(base),structuredClone(draft),'2026-10-06T10:01:00.000Z'),false,'a changed reviewed Shopify amount must block recovery');
    const malformed=structuredClone(draft);malformed.resolutions['bank-0'].otherReceipts[0].label='';assert.equal(validateApprovalTrimmedDraftExternalRows(structuredClone(base),malformed,'2026-10-06T10:01:00.000Z'),false,'an incomplete reviewed receipt component must block recovery');
  }finally{if(ordersBefore==null)fs.rmSync(ordersFile,{force:true});else fs.writeFileSync(ordersFile,ordersBefore);}
});

test('new Paytm reconciliation decisions persist exact order and transfer target snapshots',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),ordersFile=path.join(tempDir,'orders.json'),hadExpenseFile=fs.existsSync(expenseFile),expenseBefore=hadExpenseFile?fs.readFileSync(expenseFile,'utf8'):'',ordersBefore=fs.existsSync(ordersFile)?fs.readFileSync(ordersFile,'utf8'):null,stored=expenseBefore?JSON.parse(expenseBefore):{},account='Axis Bank 3448',id='BRD-PAYTM-SNAPSHOT',transfer={id:'TR-PAYTM-SNAPSHOT',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:'Counter Cash',toAccount:account,amount:50,date:'2026-10-01'};
  try{
    fs.writeFileSync(ordersFile,JSON.stringify({orders:{sale:{id:'sale-paytm-snapshot',name:'#9002',orderNumber:'9002',createdAt:'2026-10-01T10:00:00Z',processedAt:'2026-10-01T10:00:00Z',financialStatus:'paid',paymentGateways:['Paytm'],total:40,refundAmount:0}}}));
    Object.assign(stored,{expenses:{},transfers:[transfer],receipts:[],adjustments:[],vendorAdvances:[],vendorOpeningPayables:[],paytmSettlements:[],bankTruthMovements:[],bankStatements:{},bankDateOverrides:{},bankReconciliationLinks:{},bankReconciliationApprovals:{},bankReconciliationDrafts:{[id]:{id,nature:'SANKI',account,createdBy:'prashant',createdAt:'2026-10-06T10:00:00.000Z',transactions:[{date:'2026-10-01',description:'Settlement credit',reference:'PAYTM-SNAPSHOT',debit:0,credit:95,balance:1095}],summary:{from:'2026-10-01',to:'2026-10-01',openingBalance:1000,closingBalance:1095,totalDebits:0,totalCredits:95,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5'}}});fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const result=invoke('POST','/api/expenses/bank-statements/resolve',{role:'owner',body:{draftId:id,rowId:'bank-0',action:'paytm_settlement',grossAmount:100,paytmChargeAmount:5,hiddenChargeAmount:0,chargeAmount:5,orderIds:['9002'],transferIds:[transfer.id],otherReceipts:[{label:'Other Paytm receipt',amount:10}],reason:'Verified Paytm components'}});assert.equal(result.status,200,JSON.stringify(result.body));
    const resolution=JSON.parse(fs.readFileSync(expenseFile,'utf8')).bankReconciliationDrafts[id].resolutions['bank-0'];assert.deepEqual(resolution.paytmTransferTargets,[{id:transfer.id,amount:50,fromAccount:'Counter Cash',toAccount:account,fromNature:'SANKI',toNature:'SANKI'}]);assert.deepEqual(resolution.paytmOrderTargets,[{requestedId:'9002',orderId:'sale-paytm-snapshot',orderNumber:'9002',amount:40,account:'Paytm Settlement Clearing'}]);
  }finally{if(hadExpenseFile)fs.writeFileSync(expenseFile,expenseBefore);else fs.rmSync(expenseFile,{force:true});if(ordersBefore==null)fs.rmSync(ordersFile,{force:true});else fs.writeFileSync(ordersFile,ordersBefore);}
});

test('approval recovery rejects changed vendor-advance application targets',()=>{
  const account='Axis Vendor Advance Guard 3448',linked={id:'EX-ADV-LINK',nature:'SANKI',vendor:'Reviewed vendor',amount:100,paidAmount:100,status:'paid',approvedAt:'2026-10-01T09:00:00.000Z',payments:[{id:'PAY-001',amount:100,date:'2026-10-01',account,paidAt:'2026-10-01T09:00:00.000Z'}]},target={id:'EX-ADV-TARGET',nature:'SANKI',vendor:'Reviewed vendor',amount:80,paidAmount:20,status:'partially_paid',approvedAt:'2026-10-01T09:00:00.000Z',payments:[]},resolution={action:'vendor_advance_split',appIds:['EX-ADV-LINK/PAY-001'],appNet:-100,advanceAmount:50,vendor:'Reviewed vendor',advanceExpenseIds:[target.id],advanceApplications:[{expenseId:target.id,amount:50}],at:'2026-10-06T10:00:30.000Z'},draft={id:'BRD-VENDOR-ADVANCE-TARGET-GUARD',nature:'SANKI',account,transactions:[{date:'2026-10-01',description:'Vendor payment',reference:'ADV-GUARD',debit:150,credit:0,balance:850}],resolutions:{'bank-0':resolution}},base={transfers:[],expenses:{[linked.id]:linked,[target.id]:target},receipts:[],adjustments:[],vendorAdvances:[],vendorOpeningPayables:[],bankTruthMovements:[],bankReconciliationLinks:{},bankDateOverrides:{},paytmSettlements:[]};
  assert.equal(validateApprovalTrimmedDraftExternalRows(structuredClone(base),structuredClone(draft),'2026-10-06T10:01:00.000Z'),true);
  const changedAmount=structuredClone(base);changedAmount.expenses[target.id].paidAmount=40;assert.equal(validateApprovalTrimmedDraftExternalRows(changedAmount,structuredClone(draft),'2026-10-06T10:01:00.000Z'),false,'a changed outstanding amount must block recovery');
  const changedVendor=structuredClone(base);changedVendor.expenses[target.id].vendor='Different vendor';assert.equal(validateApprovalTrimmedDraftExternalRows(changedVendor,structuredClone(draft),'2026-10-06T10:01:00.000Z'),false,'a changed vendor must block recovery');
  const deleted=structuredClone(base);delete deleted.expenses[target.id];assert.equal(validateApprovalTrimmedDraftExternalRows(deleted,structuredClone(draft),'2026-10-06T10:01:00.000Z'),false,'a deleted application expense must block recovery');
});

test('a store repair failure cannot hide the persisted financial records', () => {
  const source=fs.readFileSync(path.join(__dirname,'..','modules','expenses.js'),'utf8');
  assert.match(source,/Could not read expenses\.json:[\s\S]*return blankStore\(\)/);
  assert.match(source,/Store repair failed; serving the original financial records:[\s\S]*return s/);
});

test('cash refund against a bank sale preserves the original receipt account and debits Counter Cash',()=>{
  const created=invoke('POST','/api/expenses/sales-refunds',{role:'owner',body:{nature:'SANKI',saleReference:'#SALE-CASH-REFUND',originalReceiptAccount:'Axis Bank 3448',refundAccount:'Counter Cash',amount:500,date:'2099-04-10',reason:'Customer returned item; counter cash handed back',proof:'/api/expenses/photo/refund.jpg'}});
  assert.equal(created.status,200,JSON.stringify(created.body));assert.equal(created.body.refund.originalReceiptAccount,'Axis Bank 3448');assert.equal(created.body.refund.refundAccount,'Counter Cash');
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Counter Cash',from:'2099-04-10',to:'2099-04-10'}}).body;
  const row=ledger.entries.find(x=>x.id===created.body.refund.id);assert.ok(row);assert.equal(row.debit,500);assert.equal(row.credit,0);assert.match(row.description,/#SALE-CASH-REFUND/);
  const bankLedger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SANKI',account:'Axis Bank 3448',from:'2099-04-10',to:'2099-04-10'}}).body;
  assert.equal(bankLedger.entries.some(x=>x.id===created.body.refund.id),false,'cash payout must not reduce the original bank receipt');
});

test('expense and transfer proof uploads preserve real upload errors instead of submitting empty proof',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8'),source=fs.readFileSync(path.join(__dirname,'..','modules','expenses.js'),'utf8');
  assert.match(html,/if\(!d\.success\|\|!d\.url\)throw new Error\(d\.error/);
  assert.match(html,/catch\(function\(error\)\{btn\.disabled=false;setMsg\(error&&error\.message\|\|'Transfer upload failed\.'/);
  assert.match(source,/fileSize: 30 \* 1024 \* 1024/);
  assert.match(source,/jpe\?g\|png\|webp\|heic\|heif/);
});

test('expense proof upload compresses phone photos and reports safe storage error codes',()=>{
  const source=fs.readFileSync(path.join(__dirname,'..','modules','expenses.js'),'utf8');
  assert.match(source,/image\.scaleToFit\(max,max\)/);
  assert.match(source,/max=1400/);
  assert.match(source,/image\.quality\(62\)\.getBufferAsync\(Jimp\.MIME_JPEG\)/);
  assert.match(source,/Proof storage is full/);
  assert.match(source,/could not be stored \('\+code\+'\)/);
});

test('full-volume recovery compresses retained JPEG proofs and sourcing photos in place',()=>{
  const source=fs.readFileSync(path.join(__dirname,'..','server.js'),'utf8');
  assert.match(source,/async function recoverExpenseProofStorage\(\)/);
  assert.match(source,/\['expense-proofs',1400,62,90\]/);
  assert.match(source,/\['fresh-candidates',1600,68,150\]/);
  assert.match(source,/before<minKb\*1024/);
  assert.match(source,/replacement\.length>=before\*\.97/);
  assert.match(source,/fs\.writeFileSync\(fp,replacement\)/);
  assert.match(source,/app\.listen\(PORT,[\s\S]*setImmediate\(\(\)=>recoverExpenseProofStorage\(\)/);
  assert.doesNotMatch(source,/recoverExpenseProofStorage\(\)[\s\S]*\.then\(\(\)=>app\.listen/);
});

test('all date-range reports receive one inclusive Till Date filter',()=>{
  const helper=fs.readFileSync(path.join(__dirname,'..','public','till-date-filter.js'),'utf8'),sidebar=fs.readFileSync(path.join(__dirname,'..','public','sidebar.js'),'utf8'),dashboard=fs.readFileSync(path.join(__dirname,'..','public','index.html'),'utf8');
  assert.match(helper,/till\.textContent='Till date'/);assert.match(helper,/range\.textContent='Date range'/);assert.match(helper,/from\.disabled=isTill/);assert.match(helper,/from\.value=''/);assert.match(helper,/to\.dispatchEvent\(new Event\('change'/);assert.match(helper,/MutationObserver/);assert.match(sidebar,/till-date-filter\.js/);assert.match(dashboard,/src="\/till-date-filter\.js"/);
});

test('Owner restores an omitted finalized incoming transfer once and recalculates balance',()=>{
  const file=path.join(tempDir,'expenses.json'),baseline=fs.readFileSync(file,'utf8');
  try{
    const s=JSON.parse(baseline),account='ICICI Bank 0993',recordId='BST-RESTORE';
    s.transfers=[];s.receipts=[];s.adjustments=[];s.expenses={};s.receivables={};s.vendorAdvances=[];s.bankTruthMovements=[];s.bankDateOverrides={};s.openingBalancesByNature={PERSONAL:{[account]:54.41}};
    s.bankStatements={['PERSONAL|'+account]:{transactions:{},imports:[{id:recordId,to:'2026-09-15',statementSummary:{closingBalance:60786.41},carriedReconciliationRows:[{id:'missing',bank:{date:'2026-09-13',reference:'314625916938',credit:60732,debit:0},linkedRecordIds:[]}]}],lastReconciliation:{}}};fs.writeFileSync(file,JSON.stringify(s));
    const body={nature:'PERSONAL',account,recordId,rowId:'missing',fromAccount:'IndusInd Bank 7883',reason:'Restore verified bank receipt'};
    assert.equal(invoke('POST','/api/expenses/bank-statements/restore-finalized-transfer',{role:'admin',body}).status,403);
    const result=invoke('POST','/api/expenses/bank-statements/restore-finalized-transfer',{role:'owner',body});assert.equal(result.status,200,JSON.stringify(result.body));assert.equal(result.body.balanceDifference,0);
    assert.equal(invoke('POST','/api/expenses/bank-statements/restore-finalized-transfer',{role:'owner',body}).status,409);
    const saved=JSON.parse(fs.readFileSync(file,'utf8'));assert.equal(saved.transfers.length,1);assert.equal(saved.bankStatements['PERSONAL|'+account].imports[0].balanceReconciled,true);
  }finally{fs.writeFileSync(file,baseline);}
});
test('Owner can replace a deleted expense link in finalized reconciliation with the correct transfer',()=>{
  invoke('POST','/api/expenses',{body:{ledger:'FOOD EXPENSE',vendor:'Fixture',particulars:'Fixture',amount:1,billPhoto:'/fixture.jpg',paymentType:'Cash'}});
  const expenseFile=path.join(tempDir,'expenses.json'),baseline=fs.readFileSync(expenseFile,'utf8');
  try{
    const s=JSON.parse(baseline),account='ICICI Bank 0993',recordId='BST-FINAL-CORRECTION',rowId='bank-30k';
    s.transfers=s.transfers||[];s.transfers.push({id:'TR-FINAL-30000',nature:'PERSONAL',fromNature:'PERSONAL',toNature:'PERSONAL',fromAccount:account,toAccount:'Namita 5464',amount:30000,date:'2026-09-04',classification:'internal_transfer',createdBy:'owner-user',createdAt:'2026-09-13T12:00:00Z'});
    s.bankStatements=s.bankStatements||{};s.bankStatements['PERSONAL|'+account]={transactions:{},imports:[{id:recordId,from:'2026-09-01',to:'2026-09-05',finalizedAt:'2026-09-06T10:00:00Z',finalizedBy:'owner-user',reconciliationRows:[{id:rowId,bank:{date:'2026-09-04',description:'Transfer to Namita',reference:'BANK-30000',debit:30000,credit:0,transactionId:'BTX-30000'},ledger:{id:'EX-DELETED/PAY-001',date:'2026-09-04',debit:30000,credit:0},linkedRecordIds:['EX-DELETED/PAY-001'],decision:'Matched with ledger entry',reason:'Original classification'}]}],reconciledThrough:'2026-09-05'};
    fs.writeFileSync(expenseFile,JSON.stringify(s));
    const denied=invoke('POST','/api/expenses/bank-statements/correct-finalized-link',{role:'admin',body:{nature:'PERSONAL',account,recordId,rowId,appId:'TR-FINAL-30000',reason:'Correct classification'}});assert.equal(denied.status,403);
    const corrected=invoke('POST','/api/expenses/bank-statements/correct-finalized-link',{role:'owner',body:{nature:'PERSONAL',account,recordId,rowId,appId:'TR-FINAL-30000',reason:'Expense deleted; this was an internal transfer to Namita'}});
    assert.equal(corrected.status,200,JSON.stringify(corrected.body));assert.deepEqual(corrected.body.row.linkedRecordIds,['TR-FINAL-30000']);assert.equal(corrected.body.row.corrected,true);assert.equal(corrected.body.row.correctionHistory[0].before.linkedRecordIds[0],'EX-DELETED/PAY-001');
    const saved=JSON.parse(fs.readFileSync(expenseFile,'utf8'));assert.equal(saved.bankDateOverrides['TR-FINAL-30000'].bankDate,'2026-09-04');assert.ok(saved.auditLog.some(x=>x.action==='FINALIZED_BANK_RECONCILIATION_LINK_CORRECTED'&&x.subjectId===recordId));
    const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'PERSONAL',account,from:'2026-09-04',to:'2026-09-04'}}).body.entries.find(x=>x.id==='TR-FINAL-30000');assert.equal(ledger.reconciliation.status,'reconciled');
    const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');assert.match(html,/Correct link/);assert.match(html,/correct-finalized-link/);assert.match(html,/View correction history/);assert.match(html,/Previous link:/);assert.match(html,/Corrected link:/);assert.match(html,/Changed by/);
  }finally{fs.writeFileSync(expenseFile,baseline);}
});

test('unpay preserves other payments, advances, bill and archived payment proofs',()=>{
  const file=path.join(tempDir,'expenses.json'),s=JSON.parse(fs.readFileSync(file,'utf8')),id='EX-UNPAY-PARTIAL';
  const first={id:'PAY-001',amount:40,account:'Counter Cash',proof:'/api/expenses/photo/keep.jpg',proofs:['/api/expenses/photo/keep.jpg'],paidAt:'2026-09-01T10:00:00Z'},second={id:'PAY-002',amount:60,account:'Counter Cash',proof:'/api/expenses/photo/remove.jpg',proofs:['/api/expenses/photo/remove.jpg'],paidAt:'2026-09-02T10:00:00Z'};
  s.expenses[id]={id,date:'2026-09-01',nature:'SANKI',amount:120,paidAmount:120,status:'paid',approvedAt:'2026-09-01',billPhoto:'/api/expenses/photo/bill.jpg',payments:[first,second],vendorAdvanceApplications:[{vendorAdvanceId:'ADV-KEEP',amount:20}]};fs.writeFileSync(file,JSON.stringify(s));
  const out=invoke('DELETE','/api/expenses/:id/payments/:paymentId',{role:'admin',params:{id,paymentId:'PAY-002'},body:{reason:'Wrong payment'}});assert.equal(out.status,200);
  assert.deepEqual(out.body.expense.payments,[first]);assert.equal(out.body.expense.paidAmount,60);assert.equal(out.body.expense.status,'partially_paid');assert.equal(out.body.expense.billPhoto,'/api/expenses/photo/bill.jpg');assert.equal(out.body.expense.paymentProof,first.proof);assert.equal(out.body.expense.vendorAdvanceApplications[0].amount,20);
  const saved=JSON.parse(fs.readFileSync(file,'utf8')),event=saved.auditLog.find(x=>x.subjectId===id&&x.action==='PAYMENT_REMOVED');assert.deepEqual(event.before,second);assert.equal(event.note,'Wrong payment');
  const missingProof=invoke('POST','/api/expenses/:id/pay',{role:'admin',params:{id},body:{amount:60,account:'Counter Cash',paymentType:'Cash',paymentProof:''}});assert.equal(missingProof.status,400);
  const replacement=invoke('POST','/api/expenses/:id/pay',{role:'admin',params:{id},body:{amount:60,account:'Counter Cash',paymentType:'Cash',paymentProof:'/api/expenses/photo/new-payment.jpg',reconciliationOverrideReason:'Isolated test replacement'}});
  assert.equal(replacement.status,200);assert.equal(replacement.body.expense.payments.at(-1).id,'PAY-003');assert.equal(replacement.body.expense.status,'paid');
});

test('unpay rejects reconciled and draft-linked payments without changing records or audit',()=>{
 const file=path.join(tempDir,'expenses.json'),id='EX-UNPAY-LOCK',ref=id+'/PAY-001';
 for(const mode of ['override','finalized','carried','draft','draftMultiple','origin']){
  const s=JSON.parse(fs.readFileSync(file,'utf8'));s.expenses[id]={id,date:'2026-09-01',nature:'SANKI',amount:40,paidAmount:40,status:'paid',approvedAt:'2026-09-01',payments:[{id:'PAY-001',amount:40,account:'Counter Cash',...(mode==='origin'?{bankReconciliationDraft:'D-LOCK'}:{})}]};
  s.bankDateOverrides={};s.bankStatements={};s.bankReconciliationDrafts={};
  if(mode==='override')s.bankDateOverrides[ref]={bankDate:'2026-09-01'};
  if(mode==='finalized'||mode==='carried')s.bankStatements.LOCK={imports:[{id:'BST-LOCK',[mode==='carried'?'carriedReconciliationRows':'reconciliationRows']:[{linkedRecordIds:[ref]}]}]};
  if(mode.startsWith('draft'))s.bankReconciliationDrafts.LOCK={resolutions:{row:mode==='draft'?{appId:ref}:{appIds:[ref,'OTHER']}}};
  fs.writeFileSync(file,JSON.stringify(s));
  const listed=invoke('GET','/api/expenses/list',{role:'owner',query:{search:id}}).body.expenses.find(e=>e.id===id);assert.match(listed.payments[0].unpayBlockedReason,/reconciliation/);
  const before=fs.readFileSync(file,'utf8');const out=invoke('DELETE','/api/expenses/:id/payments/:paymentId',{role:'owner',params:{id,paymentId:'PAY-001'},body:{reason:'Correction'}});assert.equal(out.status,409,mode);assert.equal(fs.readFileSync(file,'utf8'),before,mode);
 }
});

test('unpay enforces role and entity permissions even with a valid payment id',()=>{
 const params={id:'EX-UNPAY-LOCK',paymentId:'PAY-001'},body={reason:'Correction'};
 assert.equal(invoke('DELETE','/api/expenses/:id/payments/:paymentId',{role:'claimant',params,body}).status,403);
 assert.equal(invoke('DELETE','/api/expenses/:id/payments/:paymentId',{role:'samast_accounting',params,body}).status,403);
});

test('undoing a draft bank match clears its temporary lock so the payment can be unpaid',()=>{
 const file=path.join(tempDir,'expenses.json'),s=JSON.parse(fs.readFileSync(file,'utf8')),id='EX-UNPAY-AFTER-UNDO',ref=id+'/PAY-001',draftId='BRD-UNPAY-AFTER-UNDO';
 s.expenses[id]={id,date:'2026-09-25',nature:'SANKI',amount:50,paidAmount:50,status:'paid',approvedAt:'2026-09-25',payments:[{id:'PAY-001',date:'2026-09-26',amount:50,account:'IndusInd Bank 8181'}]};
 s.bankDateOverrides=s.bankDateOverrides||{};s.bankDateOverrides[ref]={bankDate:'2026-09-25',reconciliationDraft:draftId};
 s.bankReconciliationDrafts=s.bankReconciliationDrafts||{};s.bankReconciliationDrafts[draftId]={id:draftId,nature:'SANKI',account:'IndusInd Bank 8181',transactions:[{date:'2026-09-25',description:'UPI test',reference:'TEST50',debit:50,credit:0,balance:0}],summary:{from:'2026-09-25',to:'2026-09-25',openingBalance:50,closingBalance:0,totalDebits:50,totalCredits:0,validated:true},resolutions:{'bank-0':{action:'accept_match',appId:ref}},createdBy:'owner-user'};fs.writeFileSync(file,JSON.stringify(s));
 const undone=invoke('POST','/api/expenses/bank-statements/undo',{role:'owner',body:{draftId,rowId:'bank-0'}});assert.equal(undone.status,200,JSON.stringify(undone.body));
 const afterUndo=JSON.parse(fs.readFileSync(file,'utf8'));assert.equal(afterUndo.bankDateOverrides[ref],undefined);
 const unpaid=invoke('DELETE','/api/expenses/:id/payments/:paymentId',{role:'owner',params:{id,paymentId:'PAY-001'},body:{reason:'Payment was linked incorrectly'}});assert.equal(unpaid.status,200,JSON.stringify(unpaid.body));assert.equal(unpaid.body.expense.status,'approved');
});

test('a stale temporary bank-date marker from an already-undone active draft does not disable Unpay',()=>{
 const file=path.join(tempDir,'expenses.json'),s=JSON.parse(fs.readFileSync(file,'utf8')),id='EX-UNPAY-STALE',ref=id+'/PAY-001',draftId='BRD-UNPAY-STALE';
 s.expenses[id]={id,date:'2026-09-25',nature:'SANKI',amount:50,paidAmount:50,status:'paid',approvedAt:'2026-09-25',payments:[{id:'PAY-001',date:'2026-09-26',amount:50,account:'IndusInd Bank 8181'}]};
 s.bankDateOverrides={[ref]:{bankDate:'2026-09-25',reconciliationDraft:draftId}};s.bankStatements={};
 s.bankReconciliationDrafts={[draftId]:{id:draftId,nature:'SANKI',account:'IndusInd Bank 8181',transactions:[],summary:{from:'2026-09-25',to:'2026-09-25'},resolutions:{}}};fs.writeFileSync(file,JSON.stringify(s));
 const listed=invoke('GET','/api/expenses/list',{role:'owner',query:{search:id}}).body.expenses.find(e=>e.id===id);assert.equal(listed.payments[0].unpayBlockedReason,'');
 const unpaid=invoke('DELETE','/api/expenses/:id/payments/:paymentId',{role:'owner',params:{id,paymentId:'PAY-001'},body:{reason:'Remove incorrectly recorded payment'}});assert.equal(unpaid.status,200,JSON.stringify(unpaid.body));
});

test('bank reconciliation displays narration from the actual transaction marker',()=>{
  const html=fs.readFileSync(path.join(__dirname,'..','public','expenses.html'),'utf8');
  assert.match(html,/function bankNarrationForDisplay\(value\)/);
  assert.match(html,/UPI\|IMPS\|NEFT\|RTGS\|IFT\|INB\|ACH\|NACH\|ATM\|POS\|BIL\|INF\|VMT/);
  assert.match(html,/<b>BANK<\/b> · '\+esc\(bp\.particulars\)/);
  assert.doesNotMatch(html,/<b>BANK<\/b> · '\+esc\(bp\.entity\)\+' \| '\+esc\(bp\.vendor\)/);
});

test('every Axis account automatically matches fixed transfer charges and posts only the fee',()=>{
  const expenseFile=path.join(tempDir,'expenses.json'),baseline=fs.readFileSync(expenseFile,'utf8');
  try{
    const stored=JSON.parse(baseline),account='Prashant Axis 3645',date='2099-12-01',draftId='BRD-AXIS-FIXED-FEE';
    stored.transfers=(stored.transfers||[]).filter(x=>x.id!=='TR-AXIS-FIXED-FEE');
    stored.transfers.push({id:'TR-AXIS-FIXED-FEE',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'IndusInd Bank 8181',amount:5000,date,classification:'internal_transfer',createdAt:date+'T10:00:00.000Z'},{id:'TR-AXIS-HALF-FEE',nature:'SANKI',fromNature:'SANKI',toNature:'SANKI',fromAccount:account,toAccount:'Ashpreet 1919',amount:3000,date,classification:'internal_transfer',createdAt:date+'T11:00:00.000Z'});
    stored.openingBalances=stored.openingBalances||{};stored.openingBalances[account]=5005.90;
    stored.bankReconciliationDrafts=Object.fromEntries(Object.entries(stored.bankReconciliationDrafts||{}).filter(([,x])=>x.account!==account));
    stored.bankStatements=stored.bankStatements||{};delete stored.bankStatements['SANKI|'+account];delete stored.bankStatements[account];
    stored.bankReconciliationDrafts[draftId]={id:draftId,account,nature:'SANKI',transactions:[{date,description:'IMPS/P2A/626523424905/PRADEEP K',reference:'626523424905',debit:5005.90,credit:0,balance:3002.95},{date,description:'IMPS/P2A/626421932819/ARSHPREET SINGH',reference:'626421932819',debit:3002.95,credit:0,balance:0}],summary:{from:date,to:date,openingBalance:8008.85,closingBalance:0,totalDebits:8008.85,totalCredits:0,validated:true},resolutions:{},matchingPolicy:'strict_identity_v3',temporaryFile:'',createdAt:new Date().toISOString(),createdBy:'owner-user'};
    fs.writeFileSync(expenseFile,JSON.stringify(stored));
    const preview=invoke('POST','/api/expenses/bank-statements/reconcile',{role:'owner',body:{draftId,account}});assert.equal(preview.status,200,JSON.stringify(preview.body));
    const row=preview.body.rows.find(x=>x.bank&&x.app&&x.app.id==='TR-AXIS-FIXED-FEE'),half=preview.body.rows.find(x=>x.bank&&x.app&&x.app.id==='TR-AXIS-HALF-FEE');assert.equal(row.status,'matched');assert.equal(row.axisTransferCharge,true);assert.equal(row.chargeAmount,5.9);assert.equal(half.status,'matched');assert.equal(half.chargeAmount,2.95);assert.equal(preview.body.unresolved,0);
    assert.equal(preview.body.pendingPostingNet,-8.85,'only the unposted fixed bank fees enter the preview');
    const source=fs.readFileSync(path.join(__dirname,'..','modules','expenses.js'),'utf8');assert.match(source,/automaticAxisTransferCharge:true/);assert.match(source,/category:'BANK CHARGES'/);assert.match(source,/pendingReconciliationAmount\(/);assert.match(source,/amount:-pendingCharge/);
  }finally{fs.writeFileSync(expenseFile,baseline);}
});

test('report expense bank evidence requires expense visibility and the paying bank permission; shared 7883 uses its SAMAST book',()=>{
 const file=path.join(tempDir,'expenses.json'),id='EX-REPORT-LINK',account='IndusInd Bank 7883',expense={id,nature:'PERSONAL',date:'2026-10-01',status:'paid',amount:500,claimant:'private-owner',particulars:'App repair',payments:[{id:'PAY-001',date:'2026-10-01',account,amount:500}]};
 fs.writeFileSync(file,JSON.stringify({expenses:{[id]:expense},bankStatements:{[account]:{imports:[{id:'BST-REPORT',reconciliationRows:[{id:'bank-0',linkedRecordIds:[id+'/PAY-001'],bank:{date:'2026-10-01',debit:500,reference:'REPORT-UTR',description:'Bank evidence only'}}]}]}}}));
 const before=fs.readFileSync(file,'utf8');
 assert.equal(invoke('GET','/api/expenses/:id/payment-evidence',{role:'claimant',params:{id}}).status,403);
 const owner=invoke('GET','/api/expenses/:id/payment-evidence',{role:'owner',params:{id}});assert.equal(owner.status,200,JSON.stringify(owner.body));assert.equal(owner.body.payments[0].available,true,JSON.stringify(owner.body));assert.equal(owner.body.payments[0].evidence.records[0].rows[0].bank.reference,'REPORT-UTR');
 assert.equal(invoke('GET','/api/expenses/:id/payment-evidence',{role:'owner',params:{id:'EX-NO-SUCH-REPORT'}}).status,404);
 assert.equal(fs.readFileSync(file,'utf8'),before,'viewing evidence cannot mutate financial records');
});
