'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),{load}=require('../modules/order-product-images');
test('order photos fetch only requested product IDs and preserve variant images without inventory or cost requests',async()=>{
 const calls=[],client={request:async(url,options)=>{calls.push({url,options});return{ok:true,json:async()=>({products:[{id:'988001',image:{src:'https://cdn.shopify.com/main.jpg'},images:[{src:'https://cdn.shopify.com/red.jpg',variant_ids:['988002']}],variants:[{id:'988002',sku:'RED'},{id:'988003',sku:'BLUE'}]}]})};}};
 const input=[{productId:'988001'}],rows=await load(input,client,1000);assert.equal(calls.length,1);assert.match(calls[0].url,/ids=988001/);assert.doesNotMatch(calls[0].url,/inventory|cost/);assert.equal(rows.find(r=>r.variantId==='988002').image,'https://cdn.shopify.com/red.jpg');assert.equal(rows.find(r=>r.variantId==='988003').image,'https://cdn.shopify.com/main.jpg');await load(input,client,2000);assert.equal(calls.length,1);
});
test('invalid IDs, unexpected products and unsafe images are not exposed',async()=>{
 let calls=0;assert.deepEqual(await load([{productId:'../secret'}],{request:()=>{calls++;}}),[]);assert.equal(calls,0);
 const rows=await load([{productId:'988004'}],{request:async()=>({ok:true,json:async()=>({products:[{id:'988004',image:{src:'javascript:alert(1)'},variants:[]},{id:'UNREQUESTED',image:{src:'https://example.com/wrong.jpg'}}]})})});assert.deepEqual(rows,[]);
});
