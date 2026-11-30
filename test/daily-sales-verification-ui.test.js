const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');

const root=path.join(__dirname,'..');

test('daily sales verification drills down inline without a dialog',()=>{
  const html=fs.readFileSync(path.join(root,'public','sales-orders.html'),'utf8');
  const js=fs.readFileSync(path.join(root,'public','sales-orders.js'),'utf8');
  assert.match(html,/id="dailyRows"/);
  assert.match(html,/Daily sales verification/);
  assert.match(js,/daily-expansion/);
  assert.match(js,/daily-group-orders/);
  assert.match(js,/daily-order-evidence/);
  const dailyCode=js.slice(js.indexOf('const dailyStatus'),js.indexOf('function render(){'));
  assert.doesNotMatch(dailyCode,/showModal|<dialog/);
});

test('daily table keeps sales difference separate from settlement pending',()=>{
  const html=fs.readFileSync(path.join(root,'public','sales-orders.html'),'utf8');
  assert.match(html,/Settlement pending/);
  assert.match(html,/Difference/);
  assert.match(html,/Difference = sale value not covered by verified customer payment/);
});
