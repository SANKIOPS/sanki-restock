const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const { finalizedByPo } = require('../modules/lg-invoices');
const { purchaseBillingAmount, purchasePaymentStatus } = require('../modules/purchase-payment-status');
const accountingPayments = state => Object.values(state.procurementAccounting.paymentsByPo || {}).concat(Object.values(state.procurementAccounting.paymentsByInvoice || {})).flatMap(row => row.payments || []);
test('owner-confirmed 14 August LG payment reduces vendor dues without naming an account', () => {
  const source=fs.readFileSync(path.join(__dirname,'../modules/expenses.js'),'utf8'),start=source.indexOf('function procurementPayables('),end=source.indexOf('function ledgerMeta(',start);
  const context={procurementAccounting:s=>s.procurementAccounting,loadProcurementStore:()=>proc,finalizedByPo,purchaseBillingAmount,round0:Math.round,num:x=>Number(x)||0,poCostBreakdown:()=>({lines:[]}),audit:(s,_req,action,type,id,details)=>{s.audit.push({action,type,id,details});},Date,Object,Array,String,Math};
  let applyLgHistoricalPayment20260814;
  const makePo=(id,date)=>({id,vendor:'LG supplier',billNo:id,datePurchase:date,origin:'india',lines:[]});
  const proc={settings:{},pos:{P1:makePo('P1','2026-08-02'),P2:makePo('P2','2026-09-09'),P3:makePo('P3','2026-10-07')},combinedVendorInvoices:{
    C1:{id:'C1',poIds:['P1'],vendors:['LG'],lgBillNumber:'LGfirstbill',lgDate:'2026-08-02',finalized:{amountInr:342661,allocations:{P1:342661}}},
    C2:{id:'C2',poIds:['P2'],vendors:['LG'],lgBillNumber:'LG-001',lgDate:'2026-09-09',finalized:{amountInr:119794,allocations:{P2:119794}}},
    C3:{id:'C3',poIds:['P3'],vendors:['LG'],lgBillNumber:'00001',lgDate:'2026-10-07',finalized:{amountInr:18909,allocations:{P3:18909}}}
  }};
  applyLgHistoricalPayment20260814=vm.runInNewContext(source.slice(start,end)+'\napplyLgHistoricalPayment20260814;',context);
  const state={procurementAccounting:{mediator:'LG',paymentsByPo:{P1:{payments:[{id:'PPAY-001',batchPaymentId:'PPB-SEP',amount:190000,account:'Gagan Sir Cash',date:'2026-09-18'}]}}},oneTimeMigrations:{},audit:[]};
  assert.equal(applyLgHistoricalPayment20260814(state,proc),true);
  const historical=accountingPayments(state).filter(payment=>payment.batchPaymentId==='HIST-LG-20260814-290000');
  assert.equal(historical.reduce((sum,payment)=>sum+payment.amount,0),290000);
  assert.ok(historical.every(payment=>payment.date==='2026-08-14'&&payment.account===''&&payment.accountingExcluded===true));
  assert.equal(342661+119794+18909-190000-historical.reduce((sum,payment)=>sum+payment.amount,0),1364);
  assert.equal(applyLgHistoricalPayment20260814(state,proc),false,'migration is idempotent');
});

test('historical LG settlement repairs missing rows even when the legacy marker survived', () => {
  const source=fs.readFileSync(path.join(__dirname,'../modules/expenses.js'),'utf8'),start=source.indexOf('function procurementPayables('),end=source.indexOf('function ledgerMeta(',start);
  const makePo=(id,date,historical)=>({id,vendor:'China supplier',billNo:id,datePurchase:date,origin:'china',historical:!!historical,lines:[]});
  const proc={settings:{},pos:{P2:makePo('P2','2026-09-09')},combinedVendorInvoices:{
    C1:{id:'C1',poIds:['MISSING-HISTORICAL-PO'],vendors:['LG'],lgBillNumber:'LGfirstbill',lgDate:'2026-08-02',finalized:{amountInr:342661,allocations:{'MISSING-HISTORICAL-PO':342661}}},
    C2:{id:'C2',poIds:['P2'],vendors:['LG'],lgBillNumber:'LG-001',lgDate:'2026-09-09',finalized:{amountInr:119794,allocations:{P2:119794}}},
    C3:{id:'C3',poIds:['MISSING-PO-3'],vendors:['LG'],lgBillNumber:'00001',lgDate:'2026-10-07',finalized:{amountInr:18909,allocations:{'MISSING-PO-3':18909}}}
  }};
  const context={procurementAccounting:s=>s.procurementAccounting,loadProcurementStore:()=>proc,finalizedByPo,purchaseBillingAmount,round0:Math.round,roundMoney:x=>Math.round(Number(x)*100)/100,num:x=>Number(x)||0,poCostBreakdown:po=>({origin:po.origin,lines:[]}),proofList:(many,one)=>many||one&&[one]||[],sharedVendorIdentityKey:x=>String(x).toLowerCase(),vendorSearchRank:()=>0,audit:(s,_req,action,type,id,details)=>{s.audit.push({action,type,id,details});},Date,Object,Array,String,Math,Number,Map,Set};
  const apply=vm.runInNewContext(source.slice(start,end)+'\napplyLgHistoricalPayment20260814;',context);
  const staleMarker={amount:290000,appliedAt:'2026-12-01T00:00:00.000Z'};
  const state={procurementAccounting:{mediator:'LG',paymentsByPo:{P2:{payments:[{id:'PPAY-001',batchPaymentId:'PPB-SEP',amount:190000,account:'Gagan Sir Cash',date:'2026-09-18'}]}}},oneTimeMigrations:{'lg-historical-payment-2026-08-14-290000-v1':staleMarker,'lg-historical-payment-2026-08-14-290000-v2':staleMarker},audit:[]};
  assert.equal(apply(state,proc),true);
  const historical=accountingPayments(state).filter(payment=>payment.batchPaymentId==='HIST-LG-20260814-290000');
  assert.equal(historical.reduce((sum,payment)=>sum+payment.amount,0),290000);
  assert.ok(historical.some(payment=>payment.combinedInvoiceId==='C1'),'the finalized LG bill retains its settlement even after historical child purchases are unavailable');
  assert.equal(state.procurementAccounting.paymentsByInvoice.C1.payments.length,1);
  assert.equal(state.oneTimeMigrations['lg-historical-payment-2026-08-14-290000-v2'].result,'restored_missing_records');
  assert.ok(historical.every(payment=>payment.accountingExcluded===true&&payment.account===''));
  assert.equal(apply(state,proc),false,'repair marker makes the restoration idempotent');
});

test('China sourcing ledger shows the bill and payment instead of only an opening balance', () => {
  const source=fs.readFileSync(path.join(__dirname,'../modules/expenses.js'),'utf8'),start=source.indexOf('function procurementPayables('),end=source.indexOf('function applyLgHistoricalPayment20260814',start);
  const proc={settings:{exRate:12,freightPerGram:1},pos:{P1:{id:'P1',vendor:'China supplier',billNo:'CN-1',datePurchase:'2026-08-02',origin:'china',lines:[{qty:1,perPcsYuan:10,weightGrams:2}]}},combinedVendorInvoices:{C1:{id:'C1',poIds:['P1'],vendors:['China supplier'],lgBillNumber:'LG-1',lgDate:'2026-08-03',finalized:{amountInr:500,allocations:{P1:500}}}}};
  const state={procurementAccounting:{mediator:'LG',paymentsByPo:{P1:{payments:[{id:'PAY-1',batchPaymentId:'BATCH-1',amount:100,date:'2026-08-04',account:'Axis Bank 3448',reference:'UTR-1'}]}}}};
  const context={procurementAccounting:s=>s.procurementAccounting,loadProcurementStore:()=>proc,finalizedByPo,purchaseBillingAmount,round0:Math.round,roundMoney:x=>Math.round(Number(x)*100)/100,num:x=>Number(x)||0,poCostBreakdown:po=>({origin:po.origin,lines:[]}),proofList:(many,one)=>many||one&&[one]||[],sharedVendorIdentityKey:x=>String(x).toLowerCase(),vendorSearchRank:()=>0,Date,Object,Array,String,Math,Number,Map,Set};
  const project=vm.runInNewContext(source.slice(start,end)+'\nprocurementSourcingVendorBooks;',context),result=project(state,{from:'2026-08-01',to:'2026-12-21',procurementStore:proc});
  assert.equal(result.vendors.length,1);
  assert.equal(result.totalDue,400);
  assert.equal(result.vendors[0].ledgerOpeningBalance,0);
  assert.equal(result.vendors[0].ledgerRows.length,2);
  assert.equal(result.vendors[0].ledgerRows[0].type,'China purchase bill');
  assert.equal(result.vendors[0].ledgerRows[1].in,100);
  assert.deepEqual(Array.from(result.vendors[0].tags),['China purchase bills']);
});

test('finalized LG bill appears once in sourcing ledger projection with its LG date and chosen amount', () => {
  const source = fs.readFileSync(path.join(__dirname, '../modules/expenses.js'), 'utf8');
  const start = source.indexOf('function procurementPayables('), end = source.indexOf('function ledgerMeta(', start);
  const proc = { settings: {}, pos: {
    'PO-A': { id: 'PO-A', vendor: 'A', billNo: '101', datePurchase: '2026-09-01', origin: 'india', lines: [{ qty: 1, perPcsYuan: 100 }] },
    'PO-B': { id: 'PO-B', vendor: 'B', billNo: '102', datePurchase: '2026-09-02', origin: 'india', lines: [{ qty: 1, perPcsYuan: 200 }] },
    'PO-C': { id: 'PO-C', vendor: 'C', billNo: '103', datePurchase: '2026-09-03', origin: 'india', lines: [{ qty: 1, perPcsYuan: 50 }] }
  }, combinedVendorInvoices: {
    'CVI-1': { id: 'CVI-1', poIds: ['PO-A', 'PO-B'], vendors: ['A', 'B'], lgBillNumber: 'LG-501', lgDate: '2026-09-18',
      finalized: { basis: 'vendor', amountInr: 330, allocations: { 'PO-A': 110, 'PO-B': 220 } } }
  } };
  const accounting = { procurementAccounting: { mediator: 'Logistics Mediator', paymentsByPo: {
    'PO-A': { payments: [{ id: 'PAY-1', batchPaymentId: 'PPB-1', amount: 40, date: '2026-09-20' }] },
    'PO-B': { payments: [{ id: 'PAY-1', batchPaymentId: 'PPB-1', amount: 60, date: '2026-09-20' }] }
  } } };
  const context = { procurementAccounting: s => s.procurementAccounting, loadProcurementStore: () => proc,
    finalizedByPo, purchaseBillingAmount, round0: Math.round, num: x => Number(x) || 0, poCostBreakdown: () => ({ lines: [] }) };
  const project = vm.runInNewContext(source.slice(start, end) + '\nprocurementLedgerPayables;', context);
  const rows = project(accounting, true);
  assert.equal(rows.length, 1);
  const lg = rows.find(row => row.id === 'CVI-1');
  assert.equal(lg.date, '2026-09-18');
  assert.equal(lg.billNo, 'LG-501');
  assert.equal(lg.amount, 330);
  assert.equal(lg.paidAmount, 100);
  assert.equal(lg.balanceDue, 230);
  assert.equal(lg.payments.length, 1);
  assert.equal(lg.payments[0].amount, 100);
  assert.deepEqual(Array.from(lg.poIds), ['PO-A', 'PO-B']);
  assert.equal(lg.purchaseBills.length, 2);
  assert.equal(rows.find(row => row.id === 'PO-C'), undefined);
  assert.equal(lg.purchaseBills[0].comparison.quantity, 1);
  assert.equal(lg.purchaseBills[0].comparison.billValueYuan, 100);
  assert.deepEqual(Object.keys(lg.childBills), []);
  assert.equal(purchasePaymentStatus(proc.pos['PO-A'], accounting, true, {}, 110).amount, 110);
});

test('pending payments contains only finalized LG bill rows, filtered by LG date', () => {
  const source = fs.readFileSync(path.join(__dirname, '../modules/expenses.js'), 'utf8');
  const start = source.indexOf("router.get('/api/expenses/pending-payments'");
  const end = source.indexOf('\n});', start) + 4;
  let handler;
  const context = { router: { get: (_route, fn) => { handler = fn; } }, isAdmin: () => true,
    loadStore: () => ({ expenses: {}, procurementAccounting: { mediator: 'Logistics Mediator' } }),
    normalizedNature: x => x, approvalNatures: () => ['SANKI'], canApproveExpenseNature: () => true,
    procurementLedgerPayables: () => [
      { id: 'CVI-1', source: 'procurement_lg', vendor: 'Logistics Mediator', billNo: 'LG-501', date: '2026-09-18', balanceDue: 2200, paidAmount: 0 },
      { id: 'PO-9', source: 'procurement', vendor: 'Logistics Mediator', date: '2026-09-01', balanceDue: 100, paidAmount: 0 }
    ], procurementAccounting: s => s.procurementAccounting, round0: Math.round, num: x => Number(x) || 0,
    expenseLoans: require('../modules/expense-loans'), visibleLoanCatalog: () => [], roundMoney: x => Math.round(x * 100) / 100,
    Date, Object, String, Math };
  vm.runInNewContext(source.slice(start, end), context);
  let response;
  handler({ query: { nature: 'SANKI', from: '2026-09-18', to: '2026-09-18' } }, { json: value => { response = value; } });
  assert.deepEqual(Array.from(response.purchases, item => item.id), ['CVI-1']);
  assert.equal(response.totalOutstanding, 2200);
});

test('sourcing ledger LG bill expands to show purchase and vendor calculation differences', () => {
  const html = fs.readFileSync(path.join(__dirname, '../public/expenses.html'), 'utf8');
  const start = html.indexOf('    function procurementCostHtml(raw)');
  const end = html.indexOf('    var vendorPaymentProofRows=', start);
  assert.ok(start >= 0, 'procurement cost renderer boundary exists');
  assert.ok(end > start, 'renderer extraction ends before vendor proof handlers');
  const render = vm.runInNewContext(html.slice(start, end) + '\nprocurementCostHtml;', {
    esc: String, fmt: n => '₹' + n
  });
  const output = render({ source: 'procurement_lg', id: 'CVI-1', billNo: 'LG-001', date: '2026-09-18', amount: 90000,
    poIds: ['PO-A', 'PO-B'], finalized: { basis: 'vendor' }, combined: {
      combinedFreightInr: 100, localTransportationYuan: 5, fixedTransportationYuan: 0,
      extraChargesYuan: 0, exchangeRate: 10, totalWeightGrams: 30
    }, childBills: { 'PO-A': { totalQuantity: 1, billValueYuan: 2015 },
      'PO-B': { totalQuantity: 1, billValueYuan: 3825 } }, purchaseBills: [
      { id: 'PO-A', billNo: 'SBGB174', amount: 50000, comparison: { quantity: 1, billValueYuan: 2000 }, costBreakdown: { lines: [] } },
      { id: 'PO-B', billNo: 'SBGB171', amount: 40000, comparison: { quantity: 1, billValueYuan: 3800 }, costBreakdown: { lines: [] } }
    ] });
  assert.match(output, /View LG bill · LG-001/);
  assert.match(output, /Vendor bill subtotal <b>¥5,840<\/b>/);
  assert.match(output, /Our data vs vendor invoice/);
  assert.match(output, /Final total \(INR\)/);
  assert.match(output, /SBGB174 bill value \(Yuan\)/);
});

test('LG payment records partial and final allocations under one reference per payment', () => {
  const source = fs.readFileSync(path.join(__dirname, '../modules/expenses.js'), 'utf8');
  const start = source.indexOf("router.post('/api/expenses/procurement-lg/:id/pay'");
  const end = source.indexOf("router.post('/api/expenses/procurement-payables/:id/pay'", start);
  let handler, saved = 0, nonce = 0;
  const store = { procurementAccounting: { mediator: 'LG', paymentsByPo: {} } };
  const project = () => {
    const paid = id => ((store.procurementAccounting.paymentsByPo[id] || {}).payments || []).reduce((n, p) => n + p.amount, 0);
    const children = [{ id: 'PO-A', billNo: '101', supplier: 'A', balanceDue: Math.max(0, 600 - paid('PO-A')) },
      { id: 'PO-B', billNo: '102', supplier: 'B', balanceDue: Math.max(0, 400 - paid('PO-B')) }];
    return [{ id: 'CVI-1', source: 'procurement_lg', finalized: { basis: 'vendor' }, poIds: ['PO-A', 'PO-B'],
      billNo: 'LG-001', purchaseBills: children, balanceDue: children.reduce((n, p) => n + p.balanceDue, 0),
      paidAmount: paid('PO-A') + paid('PO-B') }];
  };
  const context = { router: { post: (_, fn) => { handler = fn; } }, canApprove: () => true,
    loadStore: () => store, procurementLedgerPayables: project, round0: Math.round,
    allowedPayingAccount: (_req, _nature, account) => account === 'Bank 1234' ? account : undefined,
    proofList: (many, one) => many || (one ? [one] : []), PAYMENT_TYPES: ['UPI','Bank Transfer'],
    crypto: { randomBytes: () => Buffer.from(String(++nonce).padStart(3, '0')) }, procurementAccounting: s => s.procurementAccounting,
    audit: () => {}, saveStore: () => { saved++; }, Date, Math, Number, String, Array, Set, Buffer };
  vm.runInNewContext(source.slice(start, end), context);
  const pay = (amount, account = 'Axis Bank 3448') => { let status = 200, body;
    handler({ params: { id: 'CVI-1' }, body: { amount, account, date: '2026-09-18',
      reference: 'UTR-123', paymentProofs: ['/proof.jpg'] }, user: { username: 'owner' } },
    { status(n) { status = n; return this; }, json(x) { body = x; } }); return { status, body }; };
  assert.equal(pay(100, 'Prashant Axis 3645').status, 400);
  const first = pay(250);assert.equal(first.body.success, true);assert.equal(first.body.payable.balanceDue, 750);
  assert.equal(first.body.allocations.reduce((n, a) => n + a.amount, 0), 250);
  assert.equal(new Set(first.body.allocations.map(a => a.poId)).size, 2);
  const second = pay(2000, 'Tiana 0425');assert.equal(second.body.success, true);assert.equal(second.body.appliedToBills, 750);
  assert.equal(second.body.excessCredit, 1250);assert.equal(second.body.payable.balanceDue, 0);assert.equal(second.body.payable.paidAmount, 2250);
  assert.equal(second.body.allocations.reduce((n, a) => n + a.amount, 0), 2000);
  assert.equal(pay(1).status, 400);
  assert.equal(saved, 2);
  const payments = Object.values(store.procurementAccounting.paymentsByPo).flatMap(x => x.payments);
  assert.equal(new Set(payments.map(x => x.batchPaymentId)).size, 2);
  assert.ok(payments.every(x => x.combinedInvoiceId === 'CVI-1' && x.bankReference === 'UTR-123'));
  assert.ok(payments.some(x => x.account === 'Axis Bank 3448' && x.paymentType === 'Bank Transfer'));
  assert.ok(payments.some(x => x.account === 'Tiana 0425' && x.paymentType === 'Bank Transfer'));
});

test('LG payment UI supports selecting multiple bills and explains oldest-first allocation', () => {
  const html = fs.readFileSync(path.join(__dirname, '../public/expenses.html'), 'utf8');
  assert.match(html, /LG bills covered by this payment/);
  assert.match(html, /data-lg-pay-bill/);
  assert.match(html, /Payment is applied oldest first/);
  assert.match(html, /lgBillIds:bills\.map/);
});

test('one LG payment settles selected bills oldest first before creating credit', () => {
  const source = fs.readFileSync(path.join(__dirname, '../modules/expenses.js'), 'utf8');
  const start = source.indexOf("router.post('/api/expenses/procurement-lg/:id/pay'");
  const end = source.indexOf("router.post('/api/expenses/procurement-payables/:id/pay'", start);
  let handler; const store = { procurementAccounting: { mediator: 'LG', paymentsByPo: {} } };
  const definitions = [
    { id: 'OLD', billNo: 'LG-OLD', date: '2026-08-01', poId: 'PO-OLD', amount: 100 },
    { id: 'NEW', billNo: 'LG-NEW', date: '2026-09-01', poId: 'PO-NEW', amount: 200 }
  ];
  const payables = () => definitions.map(d => { const payments = ((store.procurementAccounting.paymentsByPo[d.poId] || {}).payments || []), paid = payments.reduce((n,p) => n + p.amount, 0), due = Math.max(0, d.amount - paid); return {
    id:d.id,billNo:d.billNo,date:d.date,finalized:{},poIds:[d.poId],balanceDue:due,paidAmount:paid,
    purchaseBills:[{id:d.poId,billNo:d.billNo,supplier:'LG',balanceDue:due}]
  }; });
  vm.runInNewContext(source.slice(start,end), { router:{post:(_r,fn)=>{handler=fn;}}, canApprove:()=>true,
    loadStore:()=>store, procurementLedgerPayables:payables, round0:Math.round,
    proofList:x=>x||[], crypto:{randomBytes:()=>Buffer.from('abc')}, procurementAccounting:s=>s.procurementAccounting,
    audit:()=>{}, saveStore:()=>{}, Date, Math, Number, String, Array, Set, Buffer });
  let status=200,body; handler({params:{id:'NEW'},body:{lgBillIds:['NEW','OLD'],amount:250,account:'Axis Bank 3448',date:'2026-09-22',paymentProofs:['/proof.jpg']},user:{username:'owner'}},{status(n){status=n;return this;},json(x){body=x;}});
  assert.equal(status,200); assert.equal(body.excessCredit,0);
  assert.deepEqual(Array.from(body.billAllocations, x => [x.id,x.amount]), [['OLD',100],['NEW',150]]);
  assert.equal(payables().find(x=>x.id==='OLD').balanceDue,0);
  assert.equal(payables().find(x=>x.id==='NEW').balanceDue,50);
});

test('legacy Logistics Mediator label appears as LG without changing payment history', () => {
  const source = fs.readFileSync(path.join(__dirname, '../modules/expenses.js'), 'utf8');
  const start = source.indexOf('function procurementAccounting(s)');
  const end = source.indexOf('function loadProcurementStore()', start);
  const migrate = vm.runInNewContext(source.slice(start, end) + '\nprocurementAccounting;');
  const history = { 'PO-A': { payments: [{ amount: 250 }] } };
  const store = { procurementAccounting: { mediator: 'Logistics Mediator', paymentsByPo: history } };
  assert.equal(migrate(store).mediator, 'LG');
  assert.equal(store.procurementAccounting.paymentsByPo, history);
  assert.equal(migrate({}).mediator, 'LG');
});
