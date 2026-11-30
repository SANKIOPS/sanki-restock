const {test}=require('node:test');
const assert=require('node:assert/strict');
const {build}=require('../modules/sales-ledger');

const order=(id,overrides={})=>({
  id,name:'#'+id,createdAt:'2026-11-30T05:00:00.000Z',channel:'POS',paymentType:'Prepaid',total:100,received:100,refunded:0,orderStatus:'Confirmed',moneyJourney:[],...overrides
});
test('Sales Ledger clears only orders with exact finalized settlement evidence',()=>{
  const orders=[
    order('PAID',{moneyJourney:[{provider:'Paytm',paymentId:'TX1',batchId:'P1',amount:100,bankVerified:true,status:'Received in bank · reconciled',bankEvidence:[{account:'Axis Bank 3448',transactionId:'BANK1',reference:'UTR1',date:'2026-11-30',amount:96}]}],bankEvidence:[{account:'Axis Bank 3448',transactionId:'BANK1',reference:'UTR1',date:'2026-11-30',amount:96}]}),
    order('PENDING',{moneyJourney:[{provider:'Paytm',paymentId:'TX2',batchId:'P2',amount:100,bankVerified:false,status:'Linked · reconciliation pending',bankEvidence:[]}]}),
    order('CASH',{total:50,received:50,paymentType:'Cash',moneyJourney:[{provider:'Counter cash',amount:50,bankVerified:false,status:'Cash closing verified',references:['CLOSE1'],bankEvidence:[]}]}),
    order('UNPAID',{total:80,received:20,channel:'Website',moneyJourney:[]})
  ];
  const paymentBatches=[
    {id:'P1',status:'Posted',statusCode:'posted',gross:100,net:96,fees:4,otherDeductions:0,settlementDate:'2026-11-30',bankEvidence:[{account:'Axis Bank 3448',transactionId:'BANK1',reference:'UTR1',date:'2026-11-30',amount:96}],payments:[{transactionId:'TX1',orderId:'PAID',amount:100,net:96}]},
    {id:'P2',status:'Linked · reconciliation pending',statusCode:'ready',gross:100,net:96,fees:4,otherDeductions:0,settlementDate:'2026-11-30',bankEvidence:[],payments:[{transactionId:'TX2',orderId:'PENDING',amount:100,net:96}]}
  ];
  const ledger=build(orders,{paymentBatches});
  assert.equal(ledger.reviews.find(row=>row.orderId==='PAID').reconciled,true);
  assert.equal(ledger.reviews.find(row=>row.orderId==='CASH').reconciled,true);
  assert.equal(ledger.reviews.find(row=>row.orderId==='PENDING').reconciled,false,'another reconciled 3448 batch must not clear this order');
  assert.equal(ledger.reviews.find(row=>row.orderId==='UNPAID').reconciled,false);
  assert.equal(ledger.overview.fullyReconciled,150);
  assert.ok(ledger.concerns.some(group=>group.code==='bank_reconciliation_pending'));
  assert.ok(ledger.concerns.some(group=>group.code==='customer_payment_pending'));
  assert.equal(ledger.batches.find(batch=>batch.key==='Paytm|P1').reconciled,true);
  assert.equal(ledger.batches.find(batch=>batch.key==='Paytm|P2').reconciled,false);
});

test('unlinked provider payments remain a visible concern',()=>{
  const ledger=build([],{paymentBatches:[{id:'PX',status:'Posted',statusCode:'posted',gross:500,net:490,fees:10,settlementDate:'2026-11-30',bankEvidence:[{account:'Axis Bank 3448',transactionId:'B1',amount:490,date:'2026-11-30'}],payments:[{transactionId:'TX-X',orderId:'',amount:500,net:490}]}]});
  const batch=ledger.batches[0];
  assert.equal(batch.reconciled,false);
  assert.equal(batch.unlinkedCount,1);
  assert.ok(ledger.concerns.some(group=>group.code==='provider_payment_unlinked'));
});

test('a finalized ledger posting clears its exact order without a second bank upload',()=>{
  const ledger=build([order('HIST',{moneyJourney:[{provider:'Paytm',paymentId:'TX-H',batchId:'PH',amount:100,bankVerified:false,ledgerReconciled:true,status:'Reconciled · saved bank posting'}]})],{paymentBatches:[{id:'PH',status:'Reconciled · saved bank posting',statusCode:'posted',gross:100,net:96,fees:4,settlementDate:'2026-11-30',bankEvidence:[],payments:[{transactionId:'TX-H',orderId:'HIST',amount:100,net:96}]}]});
  assert.equal(ledger.reviews[0].reconciled,true);
  assert.equal(ledger.batches[0].reconciled,true);
  assert.equal(ledger.batches[0].bankReceived,96);
});

test('a partially covered mixed payment cannot disappear from Pending and Concerns',()=>{
  const ledger=build([order('MIXED',{total:150,received:150,moneyJourney:[{provider:'Paytm',paymentId:'TX-M',batchId:'PM',amount:100,bankVerified:true,status:'Received in bank',bankEvidence:[{account:'Axis Bank 3448',transactionId:'BM',amount:96,date:'2026-11-30'}]}]})],{paymentBatches:[{id:'PM',status:'Posted',statusCode:'posted',gross:100,net:96,fees:4,settlementDate:'2026-11-30',bankEvidence:[{account:'Axis Bank 3448',transactionId:'BM',amount:96,date:'2026-11-30'}],payments:[{transactionId:'TX-M',orderId:'MIXED',amount:100,net:96}]}]});
  assert.equal(ledger.reviews[0].reconciled,false);
  assert.ok(ledger.reviews[0].concerns.some(row=>row.code==='settlement_coverage_pending'));
  assert.ok(ledger.concerns.some(group=>group.code==='settlement_coverage_pending'));
});
