'use strict';
const {buildReport,validDate}=require('./pnl-report');
const loans=require('./expense-loans');
const {money}=require('./physical-bank-balance');
const hotel=require('./sewak-park-reporting');
const accountingEntities=require('./accounting-entities');
const { displayName } = require('../public/entity-display-names');
const START='2026-08-22',SAMAST_START='2026-08-01', list=v=>Array.isArray(v)?v:Object.values(v||{}), nature=v=>String(v||'SANKI').toUpperCase();
const active=r=>r&&!r.accountingExcluded&&!r.balanceSheetOnly&&!r.deletedAt&&!r.voided&&!r.voidedAt&&!r.reversedAt&&r.active!==false&&!['void','voided','deleted','reversed','rejected','cancelled','canceled'].includes(String(r.status||'').toLowerCase());
// Transfers are balance-sheet movements by definition. `balanceSheetOnly`
// excludes them from income/expense, but must never hide them from the
// Transfers report.
const activeTransfer=r=>r&&!r.accountingExcluded&&!r.deletedAt&&!r.voided&&!r.voidedAt&&!r.reversedAt&&r.active!==false&&!['void','voided','deleted','reversed','rejected','cancelled','canceled'].includes(String(r.status||'').toLowerCase());
const reconciliationDraftId=r=>String(r&&(
  r.bankReconciliationDraft||r.reconciliationDraft||r.bankReconciliationEvidence&&r.bankReconciliationEvidence.draftId
)||'');
const finalizedMovement=(s,r)=>active(r)&&(!reconciliationDraftId(r)||!s.bankReconciliationDrafts?.[reconciliationDraftId(r)]);
const finalizedTransfer=(s,r)=>activeTransfer(r)&&(!reconciliationDraftId(r)||!s.bankReconciliationDrafts?.[reconciliationDraftId(r)]);
const inRange=(r,from,to)=>r.date>=from&&r.date<=to;
const incomeTypes=new Set(['rental_income','hotel_income','sewak_park_hotel_income','other_income','bank_interest','bank_interest_received','asset_sale','product_sale','rental_dealer_commission','rental_documentation_fee','other']);
const balanceCost=/security|deposit|loan principal|salary advance|gst payment|gst paid|capital|asset purchase|credit[ -]?card|card repayment|\bemi\b|loan repayment|owner withdrawal|owner contribution|internal transfer/i;
const balanceReceipt=/security|deposit|loan|contribution|exchange|refund|transfer/i;

const transferRow=r=>({id:r.id,date:r.date,from:r.fromAccount,to:r.toAccount,fromEntity:nature(r.fromNature||r.nature),toEntity:nature(r.toNature||r.nature),fromReportingUnit:hotel.normalizeReportingUnit(r.fromReportingUnit),toReportingUnit:hotel.normalizeReportingUnit(r.toReportingUnit),classification:r.classification||'internal_transfer',amount:money(r.amount),note:r.note||r.reason||r.particulars||''});

function buildTransferRegister(store,{from,to,accounts,canRead,accountName,sharedAccount}){
  const options = new Map();
  function accountKey(entity, value) {
    const account = accountName(value), shared = sharedAccount(account);
    const key = JSON.stringify([shared ? 'SHARED' : entity, account]);
    if (!options.has(key)) options.set(key, {key, account, entity:shared?'SHARED':entity});
    return key;
  }
  for (const {nature:entity,account} of accounts) {
    if (canRead(entity,account)) accountKey(entity,account);
  }
  const rows = [];
  for (const transfer of list(store.transfers)) {
    if (!finalizedTransfer(store,transfer) || !inRange(transfer,from,to)) continue;
    const row = transferRow(transfer);
    if (!canRead(row.fromEntity,row.from) || !canRead(row.toEntity,row.to)) continue;
    rows.push({...row,from:accountName(row.from),to:accountName(row.to),fromKey:accountKey(row.fromEntity,row.from),toKey:accountKey(row.toEntity,row.to)});
  }
  return {accounts:[...options.values()].sort((a,b)=>a.account.localeCompare(b.account)||a.entity.localeCompare(b.entity)),rows:rows.sort((a,b)=>b.date.localeCompare(a.date))};
}

function hotelMovement(kind,r,amount,extra={}){
  return {id:r.id,reference:r.reference||r.id,date:r.date,kind,entity:'PERSONAL',reportingUnit:hotel.UNIT,account:r.account||'',category:r.category||r.ledger||kind,description:r.description||r.particulars||r.source||r.vendor||'',amount:money(amount),...extra};
}

function buildHotel(sources,{entity,from,to,accounts=[]}){
  const s=sources.expenses,warnings=[],transactions=[],personalUse=[],vardhanExpenses=[],fundsIntroduced=[],hotelInternalTransfers=[],unclassified0992Movements=[];
  const isPersonal=r=>nature(r.reportingNature||r.nature)==='PERSONAL';
  const taggedExpense=r=>active(r)&&isPersonal(r)&&hotel.isHotelExpense(r);
  const taggedExpenseIds=new Set(Object.values(s.expenses||{}).filter(taggedExpense).map(r=>r.id).concat(list(s.reconciliationExpenses).filter(taggedExpense).map(r=>r.id)));
  const taggedRefund=r=>active(r)&&list(r.sources).some(source=>taggedExpenseIds.has(source.expenseId));
  const virtual={...s,
    expenses:Object.fromEntries(Object.entries(s.expenses||{}).filter(([,r])=>taggedExpense(r)&&!balanceCost.test(r.ledger||r.category||'')).map(([id,r])=>[id,{...r,nature:'SANKI'}])),
    receipts:[],salesRefunds:[],receivables:{},
    reconciliationExpenses:list(s.reconciliationExpenses).filter(r=>taggedExpense(r)&&!balanceCost.test(r.category||r.ledger||'')).map(r=>({...r,nature:'SANKI'})),
    vendorAdvances:list(s.vendorAdvances).filter(taggedExpense).map(r=>({...r,nature:'SANKI'})),
    expenseRefunds:list(s.expenseRefunds).filter(taggedRefund).map(r=>({...r,nature:'SANKI'})),
    loanRepayments:[]
  };
  const report=buildReport({...sources,expenses:virtual,orders:{orders:{},dispatch:{}},manualSales:{sales:[]},purchases:{pos:{}},salary:{},incentives:{payments:[]},lineCorrections:{},shopifyCosts:{items:[]}},{from,to,start:START,channel:'All'});
  let expenses=0,income=0;
  for(const row of report.transactions.filter(r=>r.expenses)){
    expenses+=Number(row.expenses)||0;
    transactions.push(hotelMovement('expense',row,row.expenses));
  }
  warnings.push(...report.warnings.filter(w=>['expense','source'].includes(w.scope)).map(w=>w.reference+': '+w.message));

  for(const receipt of list(s.receipts).filter(r=>active(r)&&!r.historicalOpening&&isPersonal(r)&&inRange(r,from,to))){
    const draftId=receipt.bankReconciliationDraft||receipt.bankReconciliationEvidence?.draftId||'';
    const pending=draftId&&s.bankReconciliationDrafts?.[draftId];
    if(pending&&hotel.isHotelReceipt(receipt)){warnings.push(receipt.id+': Pending hotel receipt excluded until reconciliation is finalized.');continue;}
    if(hotel.isHotelReceipt(receipt)){
      if(loans.isLoan(receipt)||receipt.expenseRefundId||receipt.refundRecoveryExpenseId||balanceReceipt.test(receipt.receiptType||''))continue;
      income+=Number(receipt.amount)||0;
      transactions.push(hotelMovement('income',{...receipt,category:receipt.category||'Sewak Park Hotel Income'},receipt.amount));
    }else if(hotel.isHotelAccount(receipt.account)&&!pending&&!balanceReceipt.test(receipt.receiptType||'')){
      unclassified0992Movements.push(hotelMovement('unclassified',receipt,receipt.amount,{direction:'in'}));
    }
  }

  // A PERSONAL expense is disclosed as hotel-money personal use only after
  // that treatment is selected explicitly. Untagged 0992 debits remain in the
  // review queue; the bank account alone never determines their accounting.
  for(const expense of list(s.expenses).filter(r=>active(r)&&isPersonal(r)&&!hotel.isHotelExpense(r)&&!balanceCost.test(r.ledger||r.category||''))){
    for(const payment of list(expense.payments).filter(p=>finalizedMovement(s,p)&&!p.provisional&&inRange(p,from,to)&&hotel.isHotelAccount(p.account||expense.account))){
      const row=hotelMovement(hotel.isHotelPersonalUse(expense)?'personal_use':'unclassified',{...expense,id:expense.id+'/'+payment.id,date:payment.date,account:payment.account||expense.account},payment.amount,{direction:'out',sourceType:'expense'});
      if(hotel.isHotelPersonalUse(expense))personalUse.push(row);else unclassified0992Movements.push(row);
    }
  }
  for(const expense of list(s.expenses).filter(r=>active(r)&&hotel.isHotelFundedVardhanExpense(r))){
    for(const payment of list(expense.payments).filter(p=>finalizedMovement(s,p)&&!p.provisional&&inRange(p,from,to)&&hotel.isHotelAccount(p.account||expense.account))){
      const source={...expense,id:expense.id+'/'+payment.id,date:payment.date,account:payment.account||expense.account};
      vardhanExpenses.push(hotelMovement('expense',source,payment.amount,{entity:'SAMAST',direction:'out',sourceType:'expense'}));
    }
  }

  const transfers=[];
  const pendingHotelTransfers=list(s.transfers).filter(r=>activeTransfer(r)&&!finalizedTransfer(s,r)&&inRange(r,from,to)&&(hotel.isHotelAccount(r.fromAccount)||hotel.isHotelAccount(r.toAccount)));
  for(const transfer of list(s.transfers).filter(r=>finalizedTransfer(s,r)&&inRange(r,from,to))){
    const base={id:transfer.id,date:transfer.date,from:transfer.fromAccount,to:transfer.toAccount,fromEntity:nature(transfer.fromNature||transfer.nature),toEntity:nature(transfer.toNature||transfer.nature),amount:money(transfer.amount)};
    if(hotel.isHotelInternalTransfer(transfer)){
      const row={...base,classification:'hotel_internal_transfer'};hotelInternalTransfers.push(row);transfers.push(row);
    }else if(hotel.isHotelWithdrawal(transfer)){
      const row={...base,classification:'personal_use_withdrawal'};personalUse.push(hotelMovement('personal_use',{...transfer,account:transfer.fromAccount,description:(transfer.fromAccount||'')+' → '+(transfer.toAccount||'')},transfer.amount,{sourceType:'transfer'}));transfers.push(row);
    }else if(hotel.isHotelFunding(transfer)){
      const row={...base,classification:'funds_introduced'};fundsIntroduced.push(row);transfers.push(row);
    }else if(hotel.isHotelAccount(transfer.fromAccount)||hotel.isHotelAccount(transfer.toAccount)){
      unclassified0992Movements.push(hotelMovement('unclassified',{...transfer,account:hotel.isHotelAccount(transfer.fromAccount)?transfer.fromAccount:transfer.toAccount,description:(transfer.fromAccount||'')+' → '+(transfer.toAccount||'')},transfer.amount,{direction:hotel.isHotelAccount(transfer.fromAccount)?'out':'in',sourceType:'transfer'}));
    }
  }
  if(pendingHotelTransfers.length)warnings.push(pendingHotelTransfers.length+' Sewak Park transfer(s) from an unfinished bank reconciliation were excluded until finalization.');

  const usage={};
  for(const expense of list(s.expenses).filter(taggedExpense))for(const payment of list(expense.payments).filter(p=>finalizedMovement(s,p)&&!p.provisional&&inRange(p,from,to))){const account=payment.account||expense.account;if(account)usage[account]=money((usage[account]||0)+Number(payment.amount||0));}
  if(unclassified0992Movements.length)warnings.push(unclassified0992Movements.length+' ICICI Bank 0992 movement(s) still need Hotel / Personal / Transfer classification. They are excluded from hotel income and expenses.');
  const personalUseTotal=money(personalUse.reduce((sum,row)=>sum+Number(row.amount||0),0));
  const vardhanExpensesTotal=money(vardhanExpenses.reduce((sum,row)=>sum+row.amount,0));
  const fundsIntroducedTotal=money(fundsIntroduced.reduce((sum,row)=>sum+Number(row.amount||0),0));
  const internalTransfersTotal=money(hotelInternalTransfers.reduce((sum,row)=>sum+Number(row.amount||0),0));
  const result=money(income-expenses);
  return {
    success:true,entity,unit:hotel.UNIT,displayName:'Sewak Park Hotel',from,to,
    basis:'Recorded Sewak Park Hotel income minus tagged hotel operating expenses. Personal use, VARDHAN expenses paid with hotel funds, funds introduced, transfers, loan principal, refundable deposits and card repayments are excluded from the operating result.',
    resultLabel:'Cash operating surplus',
    totals:{income:money(income),expenses:money(expenses),costOfSales:0,result,personalUse:personalUseTotal,vardhanExpenses:vardhanExpensesTotal,fundsIntroduced:fundsIntroducedTotal,internalTransfers:internalTransfersTotal,unclassified0992:money(unclassified0992Movements.reduce((sum,row)=>sum+Number(row.amount||0),0))},
    accounts:accounts.filter(row=>hotel.isHotelAccount(row.name)),transactions:require('./report-expense-entries').enrichMany(s,transactions).sort((a,b)=>b.date.localeCompare(a.date)),transfers,
    personalUse:require('./report-expense-entries').enrichMany(s,personalUse), fundsIntroduced, hotelInternalTransfers, unclassified0992Movements,
    vardhanExpenses:require('./report-expense-entries').enrichMany(s,vardhanExpenses),
    otherMovements:[],paidFrom:Object.entries(usage).map(([account,amount])=>({account,amount})),
    obligations:{loans:[],security:[],tenantLiabilities:[],tenantPassThroughs:[],securityKnown:true,loanTotal:0,securityTotal:0,tenantLiabilityTotal:0,tenantPassThroughTotal:0},
    warnings:[...new Set(warnings)],
    note:'ICICI Bank 0992 remains a PERSONAL bank account. This report is a separate management view only: it does not change entities, bank evidence, reconciliation links, amounts or dates.'
  };
}

function build(sources,{entity,from,to,today,accounts=[],unit='',viewer='',sharedAccountPositions={},personalMonthSpendingRows=null,accountOwners={}}){
  const reportStart=entity==='SAMAST'?SAMAST_START:START;
  if(!accountingEntities.codes(sources.expenses).includes(entity)||!validDate(from)||!validDate(to)||from<reportStart||from>to||to>today)throw Object.assign(Error('Select an entity and valid dates from '+(entity==='SAMAST'?'1 August':'22 August')+' 2026 through today.'),{status:400});
  const s=sources.expenses, warnings=[], rows=[], match=r=>nature(r.reportingNature||r.nature)===entity;
  if(!s||typeof s.expenses!=='object')throw Object.assign(Error('Accounting records are unavailable. No totals were assumed.'),{status:409});
  const reportingUnit=hotel.normalizeReportingUnit(unit);
  if(unit&&!reportingUnit)throw Object.assign(Error('Choose a valid reporting unit.'),{status:400});
  if(reportingUnit&&entity!=='PERSONAL')throw Object.assign(Error('Sewak Park Hotel reporting is available only inside PERSONAL accounting.'),{status:400});
  if(reportingUnit===hotel.UNIT)return buildHotel(sources,{entity,from,to,accounts});
  const add=(kind,r,amount)=>rows.push({id:r.id,reference:r.reference||r.id,date:r.date,kind,sourceKind:r.kind||kind,entity,account:r.account||'',category:r.category||r.ledger||kind,description:r.description||r.particulars||r.source||r.vendor||'',amount:money(amount)});
  const confirmedRepayments=require('./confirmed-card-repayments').confirmed(sources.creditCards,s);
  const otherMovements=[];for(const e of list(s.expenses).filter(r=>active(r)&&match(r)&&balanceCost.test(r.ledger||r.category||''))){for(const p of list(e.payments).filter(p=>active(p)&&inRange(p,from,to))){otherMovements.push({id:e.id+'/'+p.id,date:p.date,category:e.ledger||e.category,description:e.particulars||e.vendor||'',account:p.account||e.account||'',amount:money(p.amount)});}}
  for(const r of otherMovements){const evidence=confirmedRepayments.get(r.id);if(evidence){r.treatment='Confirmed credit-card repayment';r.statementId=evidence.statementId;r.cardId=evidence.cardId;}}
  const reviewCosts=otherMovements.filter(r=>!confirmedRepayments.has(r.id)&&/credit[ -]?card|card repayment|\bemi\b|loan repayment/i.test(r.category));for(const r of reviewCosts)warnings.push(r.id+': '+r.category+' needs repayment/interest review. Excluded from costs; original bank payment remains unchanged.');
  let income=0,expenses=0,cogs=0,result=null,basis,resultLabel,unitEconomics,samastProfit;
  if(entity==='SANKI'){
    const report=buildReport({...sources,expenses:{...s,expenses:Object.fromEntries(Object.entries(s.expenses||{}).filter(([,r])=>!balanceCost.test(r.ledger||r.category||'')))}},{from,to,start:START,channel:'All'});
    unitEconomics=require('./sanki-unit-economics').build(report,{blocked:reviewCosts.length>0,books:s});
    unitEconomics.entries=require('./report-expense-entries').enrichMany(s,unitEconomics.entries);
    income=report.totals.netSales==null?null:money(report.totals.netSales+report.totals.otherIncome);
    expenses=report.totals.expenses;cogs=report.totals.cogs;result=report.totals.netProfit;
    warnings.push(...report.warnings.map(w=>w.reference+': '+w.message));
    basis=report.basis;resultLabel='Management profit';
    for(const r of report.transactions){if(r.netSales||r.otherIncome||r.grossSales)add('income',r,r.netSales==null?0:r.netSales+r.otherIncome);if(r.expenses)add('expense',r,r.expenses);if(r.cogs)add('cost_of_sales',{...r,category:'COGS'},r.cogs);}
  }else{
    // Reuse tested paid-cost/refund allocation rules, with a report-local copy.
    // No source nature, payment, date, evidence, or ledger is saved or retagged.
    const reportCost=r=>!balanceCost.test(r.ledger||r.category||'')||(entity==='SAMAST'&&require('./samast-profit').taxKind(r));
    const virtual={...s,expenses:Object.fromEntries(Object.entries(s.expenses||{}).filter(([,r])=>match(r)&&reportCost(r)).map(([id,r])=>[id,{...r,nature:'SANKI'}])),receipts:[],salesRefunds:[],receivables:{},
      reconciliationExpenses:list(s.reconciliationExpenses).filter(r=>match(r)&&reportCost(r)).map(r=>({...r,nature:'SANKI'})),
      vendorAdvances:list(s.vendorAdvances).filter(match).map(r=>({...r,nature:'SANKI'})),expenseRefunds:list(s.expenseRefunds).filter(match).map(r=>({...r,nature:'SANKI'})),loanRepayments:list(s.loanRepayments).filter(match).map(r=>({...r,nature:'SANKI'}))};
    const salary=entity==='SAMAST'?sources.samastSalary:{};
    const report=buildReport({...sources,expenses:virtual,orders:{orders:{},dispatch:{}},manualSales:{sales:[]},purchases:{pos:{}},salary:salary||{},incentives:{payments:[]},lineCorrections:{},shopifyCosts:{items:[]}},{from,to,start:reportStart,channel:'All'});
    for(const r of report.transactions.filter(r=>r.expenses)){expenses+=r.expenses;add('expense',r,r.expenses);}
    warnings.push(...report.warnings.filter(w=>['expense','salary','source'].includes(w.scope)).map(w=>w.reference+': '+w.message));
    const profitRentReceipts=[];
    for(const r of list(s.receipts).filter(r=>active(r)&&!r.historicalOpening&&match(r)&&inRange(r,from,to))){
      const receiptDraft=r.bankReconciliationDraft||(entity==='SAMAST'?(r.reconciliationDraft||r.bankReconciliationEvidence?.draftId):'');
      if(receiptDraft&&s.bankReconciliationDrafts?.[receiptDraft]){warnings.push(r.id+': Pending reconciliation receipt excluded.');continue;}
      if(loans.isLoan(r)||r.expenseRefundId||r.refundRecoveryExpenseId||/security|deposit|contribution|exchange|refund/i.test(r.receiptType||''))continue;
      if(!incomeTypes.has(r.receiptType)){warnings.push(r.id+': Receipt type needs review before inclusion in income.');continue;}
      if(r.receiptType==='rental_income'){profitRentReceipts.push(r);if(entity==='SAMAST')continue;}
      income+=Number(r.amount)||0;add('income',{...r,category:r.category||r.receiptType},r.amount);
    }
    if(entity==='SAMAST'){
      samastProfit=require('./samast-profit').build(s,{from,to,receipts:profitRentReceipts,costs:report.transactions.filter(r=>r.expenses),salary:salary||{}});
      samastProfit.realizedProfit=require('./vardhan-realized-profit').build(s,{from,to,today,entries:samastProfit.entries,costs:report.transactions.filter(r=>r.expenses),salary:salary||{}});
      samastProfit.realizedProfit.estimateContext=require('./vardhan-profit-estimates').context(s,from,to);
      samastProfit.realizedProfit.distribution=require('../public/vardhan-profit-calculator').calculate(samastProfit.realizedProfit.totals.profit,samastProfit.realizedProfit.estimateContext);
      samastProfit.realizedProfit.entries=require('./payment-source-links').enrich(s,require('./report-expense-entries').enrichMany(s,samastProfit.realizedProfit.entries));
      for(const rent of samastProfit.entries.filter(row=>['rent','rent_unassigned'].includes(row.profitKind)&&inRange(row,from,to))){income+=Number(rent.received)||0;add('income',{...rent,category:'Rental income',description:rent.description||rent.bankDescription||'Rent receipt'},rent.received);}
      for(const month of samastProfit.months.filter(item=>item.unassignedRent>0))warnings.push('Rent '+month.month+': classify '+money(month.unassignedRent)+' of unassigned receipt portions as rent, security or advance in Manage entries before finalizing profit.');
      if(samastProfit.gstLedger.closing>0)warnings.push('GST reconciliation: '+money(samastProfit.gstLedger.closing)+' remains payable in the running GST ledger.');
      if(samastProfit.totals.gstEvidencePending>0)warnings.push('GST reconciliation: payment evidence is still pending for '+money(samastProfit.totals.gstEvidencePending)+' of recorded GST government payments.');
      if(samastProfit.totals.tdsPending>0)warnings.push('TDS reconciliation: '+money(samastProfit.totals.tdsPending)+' remains pending until a proof-backed tenant receipt / 26AS certificate is recorded.');
      result=samastProfit.realizedProfit.totals.profit;resultLabel='Profit before income tax';
      basis=samastProfit.realizedProfit.basis;
    }else{
      result=money(income-expenses);resultLabel='Cash surplus / deficit';
      basis='Recorded income received minus approved paid costs. Transfers, loan principal and refundable security are excluded. This is a cash management view, not earned or tax-adjusted profit.';
    }
  }
  const transfers=[];
  const pendingTransfers=list(s.transfers).filter(r=>activeTransfer(r)&&reconciliationDraftId(r)&&s.bankReconciliationDrafts?.[reconciliationDraftId(r)]&&inRange(r,from,to));
  for(const r of list(s.transfers).filter(r=>finalizedTransfer(s,r)&&inRange(r,from,to))){
    const outgoing=nature(r.fromNature||r.nature)===entity,incoming=nature(r.toNature||r.nature)===entity;if(!outgoing&&!incoming)continue;
    transfers.push(transferRow(r));
  }
  const allTransfers=entity==='PERSONAL'?list(s.transfers).filter(r=>finalizedTransfer(s,r)&&r.date>=START&&r.date<=to&&((nature(r.fromNature||r.nature)==='PERSONAL')!==(nature(r.toNature||r.nature)==='PERSONAL'))).map(transferRow):transfers;
  const pendingEntityTransfers=pendingTransfers.filter(r=>[nature(r.fromNature||r.nature),nature(r.toNature||r.nature)].includes(entity));
  if(pendingEntityTransfers.length)warnings.push(pendingEntityTransfers.length+' transfer(s) from an unfinished bank reconciliation were excluded until finalization.');
  const loanRows=loans.catalog(s,to).filter(match).map(r=>({id:r.id,description:r.source,account:r.account,borrowed:r.borrowed,repaid:r.repaid,outstanding:r.outstanding,interestPaid:r.interestPaid}));
  const security=[],tenantLiabilities=[],tenantPassThroughs=[];
  if(entity==='SAMAST'){
    const r=s.rentals||{};
    for(const t of list(r.tenancies)){
      const opening=t.securityOpeningDate&&t.securityOpeningDate<=to?Number(t.securityOpening)||0:0;
      const depositRows=list(r.deposits).filter(x=>active(x)&&x.tenancyId===t.id&&x.date<=to),allocationRows=list(r.allocations).filter(x=>active(x)&&x.tenancyId===t.id&&x.kind==='security'&&x.date<=to),deposits=depositRows.reduce((n,x)=>n+Number(x.amount||0),0),used=allocationRows.reduce((n,x)=>n+Number(x.amount||0),0);
      const amount=money(opening+deposits-used);if(amount)security.push({id:t.id,description:t.tenant||t.name||t.unit||t.id,amount,evidence:[...(opening?[{date:t.securityOpeningDate,amount:opening,reference:'Opening security'}]:[]),...depositRows.map(x=>({date:x.date,amount:x.amount,reference:x.payer||x.reason||x.id})),...allocationRows.map(x=>({date:x.date,amount:-Number(x.amount||0),reference:'Applied to rent · '+(x.reason||x.id)}))]});
    }
    for(const liability of list(r.liabilities).filter(active)){
      const recognitionDate=liability.receivedDate||liability.receivedBefore||'';
      if(recognitionDate&&recognitionDate>to)continue;
      const received=Number(liability.receivedAmount||0),settlements=list(liability.settlements).filter(active).filter(item=>!item.date||item.date<=to),returned=settlements.reduce((sum,item)=>sum+Number(item.amount||0),0),outstanding=money(Math.max(0,received-returned));
      tenantLiabilities.push({id:liability.id,description:liability.label||liability.tenant||liability.id,kind:liability.kind||'refundable_tenant_money',received:money(received),returned:money(returned),outstanding,evidenceStatus:liability.sourceEvidenceStatus||'',evidenceNote:liability.sourceEvidenceNote||'',settlements:settlements.map(item=>({date:item.date,amount:item.amount,reference:item.reference||item.expenseId||item.id,account:item.account||''}))});
    }
    for(const settlement of list(r.passThroughSettlements).filter(active)){
      const collection=settlement.collection||{},payment=settlement.payment||{};
      if(collection.date&&collection.date>to&&payment.date&&payment.date>to)continue;
      const collected=collection.date&&collection.date<=to?Number(settlement.amount||0):0,paid=payment.date&&payment.date<=to?Number(settlement.amount||0):0,outstanding=money(collected-paid);
      tenantPassThroughs.push({id:settlement.id,description:(settlement.tenant||settlement.tenancyId||'Tenant')+' · '+(settlement.kind||'pass-through')+' · '+(settlement.period||''),collected:money(collected),paid:money(paid),outstanding,collection,payment});
    }
    if(!s.rentals)warnings.push('Rental security register is unavailable; security owed is not assumed to be zero.');
  }
  const usage={};
  for(const e of list(s.expenses).filter(r=>active(r)&&match(r))){for(const p of list(e.payments).filter(p=>active(p)&&!p.provisional&&inRange(p,from,to))){const account=p.account||e.account;if(!account)continue;usage[account]=money((usage[account]||0)+Number(p.amount||0));}}
  for(const feed of sources.feeds||[])if(feed.required&&feed.status!=='ready')warnings.push(feed.name+' is '+feed.status+'. Report may be incomplete.');
  if(reviewCosts.length)result=null;
  const transactions=require('./report-expense-entries').enrichMany(s,rows).sort((a,b)=>b.date.localeCompare(a.date));
  const response={success:true,entity,...(entity==='SAMAST'?{displayName:displayName(entity)}:{}),from,to,basis,resultLabel,otherMovements,...(unitEconomics?{unitEconomics}:{}),...(samastProfit?{samastProfit}:{}),totals:{income:income==null?null:money(income),expenses:money(expenses),costOfSales:money(cogs),result:result==null?null:money(result)},accounts,transactions,transfers,paidFrom:Object.entries(usage).map(([account,amount])=>({account,amount})),obligations:{loans:loanRows,security,tenantLiabilities,tenantPassThroughs,securityKnown:entity!=='SAMAST'||!!s.rentals,loanTotal:money(loanRows.reduce((n,r)=>n+r.outstanding,0)),securityTotal:money(security.reduce((n,r)=>n+r.amount,0)),tenantLiabilityTotal:money(tenantLiabilities.reduce((n,r)=>n+r.outstanding,0)),tenantPassThroughTotal:money(tenantPassThroughs.reduce((n,r)=>n+r.outstanding,0))},warnings:[...new Set(warnings)],note:'Account balances cover all money held in those accounts, including borrowed money and deposits. Shared bank money is not allocated to an entity by this report. Personal spending by paying account does not prove that rental income funded it. Transfers are shown once and are not additional expenses. No automatic debts are created.'};
  if(entity==='PERSONAL'){
    const loanAccountChecks=Object.fromEntries(accounts.map(row=>[row.name,{matched:row.reconciled===true&&row.balance!=null,reconciledThrough:row.reconciledThrough||'',closingBalance:row.balance,warnings:row.warnings||[]} ]));
    response.personal=require('./personal-accounting-report').build(s,{from,to,viewer,spendingRows:transactions,monthSpendingRows:personalMonthSpendingRows||transactions,accounts,transfers,allTransfers,loanAccountChecks,sharedAccountPositions,accountOwners});
    response.basis=response.personal.basis;
    response.note='Personal spending is counted once. Permanent owner withdrawals stay separate from repayable business money. Source reviews affect this management report only; bank evidence, amounts, dates and reconciliations remain unchanged.';
    if(response.personal.review.rows.length)response.warnings.unshift(response.personal.review.rows.length+' personal payment source(s) need review before money taken by entity is complete.');
    if(response.personal.review.transferRows.length)response.warnings.unshift(response.personal.review.transferRows.length+' cross-entity transfer purpose(s) need confirmation; none were assumed permanent.');
    if(response.personal.moneyTaken.pendingAccountPositions.length)response.warnings.unshift(response.personal.moneyTaken.pendingAccountPositions.length+' shared-account source equation(s) do not yet reconcile; no business money was assumed used personally from those equations.');
    if(response.personal.settlements.unappliedSettlements.length)response.warnings.unshift(response.personal.settlements.unappliedSettlements.length+' repayment(s) exceed the earlier linked temporary balance; the excess remains unmatched and changes no due amount.');
    response.warnings.unshift(...response.personal.integrity.blockers);
  }
  return response;
}
function expenseRows(report, canRead=()=>true) {
  const scope=report.unit||report.entity;
  const source=report.samastProfit
    ? report.samastProfit.entries.flatMap(row=>{
        if(row.profitKind==='expense')return [{...row,amount:row.expense}];
        if(row.profitKind!=='tax')return [];
        return [['gstLateFee','GST Late Fee'],['gstInterest','GST Interest Fee']]
          .filter(([key])=>row[key])
          .map(([key,category])=>({...row,id:row.id+'/'+key,category,feeCategory:category,amount:row[key]}));
      })
    : report.personal?.spending?.entries||report.transactions.filter(row=>row.kind==='expense');
  return source.filter(row=>inRange(row,report.from,report.to)&&canRead(row)).map(row=>({...row,
    expenseEntity:scope,
    category:row.feeCategory||row.appExpense?.category||row.appRecord?.category||row.category||'Uncategorized',
    categoryGroup:row.categoryGroup||row.appExpense?.categoryGroup||row.appRecord?.categoryGroup||'Ungrouped'
  }));
}

function buildCombinedExpenses(sources,{entities,from,to,today,viewer,canRead}){
  // Expense payments do not use order sales, stock costs or collections.
  // Keep the same expense, payroll, refund and reporting-unit rules as each workbook.
  const expenseSources={...sources,orders:{},manualSales:{sales:[]},purchases:{},opening:{},shopifyCosts:{items:[]}};
  const scopes=entities.map(entity=>({entity}));
  if(entities.includes('PERSONAL'))scopes.push({entity:'PERSONAL',unit:hotel.UNIT});
  const effectiveFrom=from<START?START:from,rows=new Map();
  if(to>=effectiveFrom){
    for(const scope of scopes){
      const book=build(expenseSources,{...scope,from:effectiveFrom,to,today,viewer});
      for(const row of expenseRows(book,canRead)){
        const existing=rows.get(row.id);
        if(!existing){rows.set(row.id,row);continue;}
        // A legacy posting may also appear in its original book. Use the
        // final reporting entity when the same payment ID is present twice.
        const expense=sources.expenses.expenses?.[row.appExpense?.id||row.id.split('/')[0]];
        if(expense?.reportingNature===scope.entity&&row.expenseEntity!==existing.expenseEntity)rows.set(row.id,row);
      }
    }
  }
  return {expenseScopes:scopes.map(scope=>scope.unit||scope.entity),expenseFrom:effectiveFrom,
    expenseRows:[...rows.values()].sort((a,b)=>b.date.localeCompare(a.date))};
}

module.exports={build:(sources,options)=>require('./payment-source-links').enrich(sources.expenses,build(sources,options)),buildTransferRegister,buildCombinedExpenses,expenseRows,START,SAMAST_START};
