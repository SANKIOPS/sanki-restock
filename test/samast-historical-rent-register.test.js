'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {applyHistoricalRentRegisterMigration}=require('../modules/rental-register');
const register=require('../modules/samast-historical-rent-register');

test('historical rent-register import is exact, idempotent and leaves accounting movements untouched',()=>{
 const s={oneTimeMigrations:{},expenses:{E:{id:'E',amount:1}},receipts:[{id:'R',amount:2}],transfers:[{id:'T',amount:3}],rentals:{tenancies:[],invoices:[],deposits:[],allocations:[],credits:[],reminders:[],activity:[],tdsEvidence:[],leaseMonths:[],taxLedger:[],historicalRentRegister:[],revision:1,automation:{}}},movements=JSON.stringify({expenses:s.expenses,receipts:s.receipts,transfers:s.transfers});
 assert.equal(applyHistoricalRentRegisterMigration(s,'2026-12-12T14:00:00.000Z'),true);assert.equal(s.rentals.historicalRentRegister.length,6);assert.equal(applyHistoricalRentRegisterMigration(s,'2026-12-12T14:01:00.000Z'),false);assert.equal(s.rentals.historicalRentRegister.length,6);assert.equal(JSON.stringify({expenses:s.expenses,receipts:s.receipts,transfers:s.transfers}),movements);
 const aug=register.forStoreMonths(s,['2026-08']);assert.equal(aug.length,5);assert.equal(aug.reduce((sum,row)=>sum+row.baseRent,0),431802);assert.equal(aug.reduce((sum,row)=>sum+row.actualReceived,0),461527.2);
});

test('historical rent-register validation rejects inconsistent accounting arithmetic',()=>{
 const row={...register.rows[0],netRent:1};assert.throws(()=>register.validate(row),/total amount - TDS/);
});
