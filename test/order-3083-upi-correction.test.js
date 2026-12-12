'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {applyOrder3083UpiCorrection}=require('../modules/expenses');
const order={id:'19079506002172',orderNumber:3083,name:'#3083',channel:'POS',processedAt:'2026-12-09T12:38:00+05:30',total:2998,refundAmount:0,note:'220188 shivam\nReceived via UPI but accidentally recorded as cash receipt',paymentGateways:['Cash'],paymentTransactions:[{id:'cash-3083',kind:'sale',status:'success',gateway:'Cash',amount:2998}]};
test('owner-confirmed order 3083 correction removes cash rounding and preserves exact UPI receipt',()=>{
 const s={oneTimeMigrations:{},saleAllocationOverrides:{},paytmShopifyPayments:{},bankDateOverrides:{},auditLog:[],auditSeq:0};
 assert.equal(applyOrder3083UpiCorrection(s,{[order.id]:order}),true);const allocation=s.saleAllocationOverrides['SHOPIFY/'+order.id];
 assert.deepEqual([allocation.gross,allocation.cashAmount,allocation.nonCashAmount,allocation.nonCashAccount],[2998,0,2998,'Paytm Settlement Clearing']);
 assert.deepEqual([s.paytmShopifyPayments[order.id].cashAmount,s.paytmShopifyPayments[order.id].paytmAmount],[0,2998]);
 assert.equal(s.oneTimeMigrations['correct-shopify-3083-cash-to-upi-2026-12-09-v1'].from.amount,3000);assert.equal(s.auditLog.at(-1).action,'SALE_PAYMENT_METHOD_CORRECTED');
 assert.equal(applyOrder3083UpiCorrection(s,{[order.id]:order}),false);
});
test('order 3083 correction refuses changed or reconciled evidence',()=>{
 for(const changed of [{...order,total:3000},{...order,note:'Cash received'},{...order,paymentTransactions:[{...order.paymentTransactions[0],amount:3000}]}]){const s={oneTimeMigrations:{},bankDateOverrides:{},auditLog:[],auditSeq:0};assert.equal(applyOrder3083UpiCorrection(s,{[order.id]:changed}),true);assert.equal(s.saleAllocationOverrides,undefined);assert.match(s.oneTimeMigrations['correct-shopify-3083-cash-to-upi-2026-12-09-v1'].result,/mismatch/);}
 const s={oneTimeMigrations:{},bankDateOverrides:{['SHOPIFY/'+order.id]:{bankTransactionId:'LOCKED'}},auditLog:[],auditSeq:0};applyOrder3083UpiCorrection(s,{[order.id]:order});assert.equal(s.saleAllocationOverrides,undefined);
});
