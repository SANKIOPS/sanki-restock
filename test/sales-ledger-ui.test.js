const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const root=path.join(__dirname,'..');

test('sales evidence is embedded in Orders while old Ledgers links redirect',()=>{
  const html=fs.readFileSync(path.join(root,'public','expenses.html'),'utf8');
  const js=fs.readFileSync(path.join(root,'public','sales-ledger.js'),'utf8');
  assert.doesNotMatch(html,/data-t="salesledger">Sales ledger/);
  assert.match(html,/location\.replace\('\/sales-orders\.html/);
  assert.match(js,/renderData/);
  for(const label of ['Overview','Daily Sales','Settlements','Pending & Concerns'])assert.match(js,new RegExp(label.replace('&','&')));
  assert.match(js,/\/api\/orders-ledger\/integrated/);
  assert.match(js,/data-sl-open/);
  assert.match(js,/Finalized ledger evidence/);
  assert.doesNotMatch(js,/showModal|<dialog/);
});

test('Reports reuses the ledger with shared dates for receipts and settlement batches',()=>{
  const vm=require('node:vm');
  const html=fs.readFileSync(path.join(root,'public','compact-reports.html'),'utf8');
  assert.match(html,/data-view="receipts" hidden>Receipts &amp; Settlements/);
  assert.match(html,/<script src="\/sales-ledger\.js\?/);
  const window={};
  vm.runInNewContext(fs.readFileSync(path.join(root,'public','sales-ledger.js'),'utf8'),{
    window,document:{getElementById:()=>true}
  });
  const host={};
  const data={orders:[],salesLedger:{
    reviews:[{orderId:'today',date:'2026-12-23'},{orderId:'older',date:'2026-12-22'}],
    days:[{date:'2026-12-23',totalSales:111.11,groups:[]},{date:'2026-12-22',totalSales:222.22,groups:[]}],
    batches:[
      {key:'old',provider:'Older order paid in period',orderIds:['older'],date:'2026-12-23',amount:100,reconciled:true},
      {key:'later',provider:'In-period order paid later',orderIds:['today'],date:'2026-12-24',amount:200,reconciled:true},
      {key:'unlinked',provider:'Unlinked payout in period',date:'2026-12-23',amount:300,reconciled:false}
    ]
  }};
  const range={from:'2026-12-23',to:'2026-12-23',bySettlementDate:true};
  window.SalesLedger.renderData(host,data,'daily',range);
  assert.match(host.innerHTML,/₹111\.11/);
  assert.doesNotMatch(host.innerHTML,/₹222\.22|type="date"/);
  window.SalesLedger.renderData(host,data,'settlements',range);
  assert.match(host.innerHTML,/Older order paid in period/);
  assert.match(host.innerHTML,/Unlinked payout in period/);
  assert.doesNotMatch(host.innerHTML,/In-period order paid later|type="date"/);
  window.SalesLedger.renderData(host,data,'settlements',{...range,bySettlementDate:false,ids:new Set(['today'])});
  assert.match(host.innerHTML,/In-period order paid later/);
  assert.doesNotMatch(host.innerHTML,/Older order paid in period/);
});
