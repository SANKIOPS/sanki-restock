const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const root=path.join(__dirname,'..');

test('Ledgers exposes the automatic four-tab Sales Ledger',()=>{
  const html=fs.readFileSync(path.join(root,'public','expenses.html'),'utf8');
  const js=fs.readFileSync(path.join(root,'public','sales-ledger.js'),'utf8');
  assert.match(html,/data-t="salesledger">Sales ledger/);
  assert.match(html,/window\.SalesLedger\.render/);
  for(const label of ['Overview','Daily Sales','Settlements','Pending & Concerns'])assert.match(js,new RegExp(label.replace('&','&')));
  assert.match(js,/\/api\/orders-ledger\/integrated/);
  assert.match(js,/data-sl-open/);
  assert.match(js,/Finalized ledger evidence/);
  assert.doesNotMatch(js,/showModal|<dialog/);
});
