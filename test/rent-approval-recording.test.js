'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
test('Owner rent decision records only the same approved bank row and original actual rent portion',async()=>{
 const calls=[],root={},q={id:'APPROVAL',draftId:'D',rowId:'bank-7',kind:'rent',bank:{amount:107990},data:{tenancyId:'T',rentMonth:'2026-11',baseRent:100000,gst:18000,tds:10000,actual:107990,varianceReason:'Part payment, balance due later',receiptProof:'/api/expenses/photo/rent.png'},note:'Bank rent receipt'};
 vm.runInNewContext(fs.readFileSync('public/attention-fixes.js','utf8'),{window:root,URLSearchParams,Date,Intl,fetch:async(url,options)=>{calls.push({url,body:options?.body&&JSON.parse(options.body)});return{ok:true,json:async()=>({success:true,revision:2})};}});
 await root.AttentionFixes.decideRent(q,'approve','Owner confirmed the explanation');assert.match(calls[1].url,/rentals\/workflow/);assert.equal(calls[1].body.decision,'approve');assert.match(calls[2].url,/bank-statements\/create-rental/);assert.equal(calls[2].body.rowId,'bank-7');assert.equal(calls[2].body.draftId,'D');assert.equal(calls[2].body.baseRent,100000);assert.equal(calls[2].body.varianceReason,q.data.varianceReason);assert.equal(calls[2].body.amount,undefined);
 calls.length=0;await root.AttentionFixes.decideRent(q,'reject','Not agreed');assert.equal(calls.length,2);assert.equal(calls.some(c=>c.url.includes('create-rental')),false);
});
