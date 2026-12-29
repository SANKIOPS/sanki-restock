const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
const root={SamastMonthlyLedger:require('../public/samast-monthly-ledger')};vm.runInNewContext(fs.readFileSync('public/samast-summary-inline.js','utf8'),{window:root});
const charge=(month)=>({date:month+'-01',month,debit:62640,credit:0,baseRent:58000,gst:10440,tds:5800,floor:'Top Floor'});
const receipt=(date,amount,allocations,extra={})=>({date,credit:amount,debit:0,allocations,reference:'REC-1',floor:'Top Floor',...extra});
test('Summary includes full Ajaybir receipt and excess, matching register calculation',()=>{
 const p={months:[{entries:[{id:'REC-1',paymentEvidence:{links:[{href:'exact'}]}}]}],ledger:[charge('2026-11'),receipt('2026-11-06',68440,[{month:'2026-11',amount:62640}],{excessRentMonth:'2026-11'})]};
 const before=JSON.stringify(p),m=root.SamastSummaryInline.rentModel(p,{from:'2026-11-01',to:'2026-11-30'});
 assert.equal(m.actual,68440);assert.equal(m.excess,5800);assert.equal(m.pending,0);assert.equal(m.dates,'2026-11-06');assert.equal(m.reason,'Not recorded');assert.equal(m.receiptMonths[0].receipts[0].paymentEvidence.links[0].href,'exact');assert.equal(JSON.stringify(p),before);
});
test('Summary keeps pending and excess separate across months and excludes security from actual received',()=>{
 const p={months:[],ledger:[charge('2026-10'),charge('2026-11'),receipt('2026-10-06',68440,[{month:'2026-10',amount:68440}],{varianceReason:'Tenant paid extra'}),receipt('2026-11-06',60000,[{month:'2026-11',amount:60000}]),receipt('2026-11-07',1000,[{month:'2026-11',amount:1000}],{type:'Security adjusted'}),receipt('2026-12-06',500,[{month:'2026-12',amount:500}])]};
 const m=root.SamastSummaryInline.rentModel(p,{from:'2026-10-01',to:'2026-11-30'});
 assert.equal(m.actual,128440);assert.equal(m.pending,1640);assert.equal(m.excess,5800);assert.match(m.reason,/Tenant paid extra/);assert.equal(m.receiptMonths.length,2);
});
