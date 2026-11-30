const {test}=require('node:test');
const assert=require('node:assert/strict');
const {build,orderMetrics}=require('../modules/daily-sales-verification');

const order=(overrides={})=>({
  id:'O1',
  createdAt:'2026-11-29T18:30:00.000Z',
  channel:'POS',
  paymentType:'Prepaid',
  total:100,
  received:100,
  refunded:0,
  orderStatus:'Confirmed',
  moneyJourney:[],
  ...overrides
});

test('bank-verified provider payment is fully verified',()=>{
  const row=orderMetrics(order({moneyJourney:[{provider:'Paytm',paymentId:'T1',amount:100,bankVerified:true,status:'Received in bank'}]}),{paymentBatches:[{payments:[{transactionId:'T1',net:96}]}]});
  assert.equal(row.bankReceived,9600);
  assert.equal(row.providerDeductions,400);
  assert.equal(row.settlementPending,0);
  assert.equal(row.difference,0);
  assert.equal(row.status,'verified');
});

test('canonical finalized ledger posting remains reconciled without re-uploading bank evidence',()=>{
  const row=orderMetrics(order({moneyJourney:[{provider:'Paytm',paymentId:'T1',amount:100,bankVerified:false,ledgerReconciled:true,status:'Reconciled · saved bank posting'}]}),{paymentBatches:[{payments:[{transactionId:'T1',net:96}]}]});
  assert.equal(row.bankReceived,9600);
  assert.equal(row.settlementPending,0);
  assert.equal(row.status,'verified');
});

test('customer payment awaiting provider settlement is not a sales difference',()=>{
  const row=orderMetrics(order({channel:'Website',moneyJourney:[{provider:'GoKwik',amount:100,bankVerified:false,status:'With GoKwik'}]}));
  assert.equal(row.difference,0);
  assert.equal(row.settlementPending,10000);
  assert.equal(row.status,'settlement_pending');
});

test('unpaid customer balance is a difference needing review',()=>{
  const row=orderMetrics(order({total:300,received:100}));
  assert.equal(row.difference,20000);
  assert.equal(row.status,'needs_review');
});

test('verified counter cash is separate from bank receipt',()=>{
  const row=orderMetrics(order({moneyJourney:[{provider:'Counter cash',amount:100,bankVerified:false,status:'Cash closing verified'}]}));
  assert.equal(row.bankReceived,0);
  assert.equal(row.cashVerified,10000);
  assert.equal(row.settlementPending,0);
  assert.equal(row.status,'verified');
});

test('cash closing pending stays settlement pending',()=>{
  const row=orderMetrics(order({moneyJourney:[{provider:'Counter cash',amount:100,bankVerified:false,status:'Cash received · closing pending'}]}));
  assert.equal(row.settlementPending,10000);
  assert.equal(row.status,'settlement_pending');
});

test('daily output uses India date and exposes channel and source drilldowns',()=>{
  const rows=build([
    order({id:'P',createdAt:'2026-11-29T18:30:00.000Z',moneyJourney:[{provider:'Paytm',paymentId:'T',amount:100,bankVerified:true,status:'Received in bank'}]}),
    order({id:'W',createdAt:'2026-11-30T02:00:00.000Z',channel:'Website',paymentType:'COD',total:200,received:200,moneyJourney:[{provider:'Velocity',amount:200,bankVerified:false,status:'With Velocity'}]})
  ],{paymentBatches:[{payments:[{transactionId:'T',net:96}]}]});
  assert.equal(rows.length,1);
  assert.equal(rows[0].date,'2026-11-30');
  assert.equal(rows[0].totalSales,300);
  assert.ok(rows[0].groups.some(group=>group.key==='channel_pos'&&group.orderIds[0]==='P'));
  assert.ok(rows[0].groups.some(group=>group.key==='channel_website_cod'&&group.orderIds[0]==='W'));
  assert.ok(rows[0].groups.some(group=>group.key==='source_velocity'));
});

test('Velocity net payout allocation is paise-exact across linked orders',()=>{
  const payout=id=>({id,createdAt:'2026-11-30T02:00:00.000Z',channel:'Website',paymentType:'COD',total:100,received:100,refunded:0,orderStatus:'Confirmed',moneyJourney:[{provider:'Velocity',batchId:'V1',amount:100,bankVerified:true,status:'Received in bank'}],velocityPayouts:[{batchId:'V1',gross:300,net:100,orderCodAmount:100,bankVerified:true}]});
  const day=build([payout('A'),payout('B')])[0];
  assert.equal(day.bankReceived,66.67);
  assert.equal(day.providerDeductions,133.33);
  assert.equal(day.settlementPending,0);
});

test('refunds and cancellations do not create false unpaid balances',()=>{
  const refunded=orderMetrics(order({total:100,received:100,refunded:100,orderStatus:'Refunded'}));
  const cancelled=orderMetrics(order({total:100,received:0,cancelledAt:'2026-11-30'}));
  assert.equal(refunded.difference,0);
  assert.equal(cancelled.difference,0);
  assert.equal(cancelled.status,'verified');
});
