const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
const root={};vm.runInNewContext(fs.readFileSync('public/vardhan-tax-tabs.js','utf8').replace('root.VardhanTaxTabs={','root.inspectDifference=correctionLinks;root.VardhanTaxTabs={'),{window:root,URLSearchParams});
const receipt=(id,tenancyId,gstReceived,historicalRegister=false)=>({id,tenancyId,gstReceived,historicalRegister,paymentEvidence:{links:historicalRegister?[]:[{href:'/reconciliation-entry.html?source='+id+'&row=bank-2&draft=exact'}]}});
test('GST shortfall routes only to the affected floor receipt, retaining its exact row link',()=>{
 const entries=[receipt('REC-00573','first',16065),receipt('REC-00196','basement',12510),receipt('REC-00207','basement',625.5)];
 const data={parties:[{tenant:'Luj',months:[{month:'2026-09',charges:[{tenancyId:'first',floor:'1st Floor',gst:16868.16},{tenancyId:'basement',floor:'Basement',gst:13135.5}],entries}]}]};
 const result=root.inspectDifference(data,{tenant:'Luj',month:'2026-09',difference:803.16});
 assert.equal(result.floors.length,1);assert.equal(result.floors[0].difference,803.16);assert.equal(result.entries.length,1);assert.equal(result.links.length,1);assert.equal(result.links[0].href,entries[0].paymentEvidence.links[0].href);assert.match(result.reason,/1st Floor/);
});
test('a missing-floor receipt does not send the user to another floor’s matched receipt',()=>{
 const data={parties:[{tenant:'Luj',months:[{month:'2026-11',charges:[{tenancyId:'first',floor:'2nd Floor',gst:16868.16},{tenancyId:'basement',floor:'Basement',gst:13135.5}],entries:[receipt('REC-00613','basement',13135.5)]}]}]};
 const result=root.inspectDifference(data,{tenant:'Luj',month:'2026-11',difference:16868.16});assert.equal(result.entries.length,0);assert.equal(result.links.length,0);assert.equal(result.floors[0].floor,'2nd Floor');
});
test('historical GST shows the affected saved figure without fabricating a bank link',()=>{
 const data={parties:[{tenant:'Luj',months:[{month:'2026-08',charges:[{tenancyId:'first',floor:'1st Floor',gst:16868.16}],entries:[receipt('HIST-1','first',16065,true)]}]}]};
 const result=root.inspectDifference(data,{tenant:'Luj',month:'2026-08',difference:803.16});assert.equal(result.entries[0].historicalRegister,true);assert.equal(result.links.length,0);assert.equal(result.floors[0].received,16065);
});

test('security GST difference opens its exact approved set-off instead of an unrelated bank receipt',()=>{
 const entry={id:'RA-1/RENT',tenancyId:'first',gstReceived:16867.8,securityApplied:101206.84,approvalId:'SEC-SETOFF-exact'};
 const data={parties:[{tenant:'Luj',months:[{month:'2026-11',charges:[{tenancyId:'first',floor:'2nd Floor',gst:16868.16}],entries:[entry]}]}]};
 const result=root.inspectDifference(data,{tenant:'Luj',month:'2026-11',difference:.36});assert.equal(result.links.length,1);assert.equal(result.links[0].kind,'security_setoff');assert.match(result.links[0].href,/securitySetoff=SEC-SETOFF-exact/);assert.equal(result.floors[0].difference,.36);
});
