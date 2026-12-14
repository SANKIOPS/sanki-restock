'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),trail=require('../public/personal-loan-trail');

test('loan funds trail closes the account bridge and allocates debits chronologically',()=>{
  const ledger={balance:50,reconciled:true,reconciledThrough:'2026-10-20',entries:[
    {id:'EX-1/PAY-1',date:'2026-10-20',kind:'expense',entity:'PERSONAL',description:'Recorded expense',reference:'EX-1',credit:0,debit:30,balance:50},
    {id:'REC-OTHER',date:'2026-10-18',kind:'receipt',description:'Other receipt',reference:'REC-OTHER',credit:20,debit:0,balance:80},
    {id:'TR-BUSINESS',date:'2026-10-16',kind:'transfer',description:'Transfer to SANKI · Axis Bank 3448',reference:'TR-BUSINESS',credit:0,debit:50,balance:60},
    {id:'REC-LOAN',date:'2026-10-15',kind:'loan_received',description:'Loan received',reference:'REC-LOAN',credit:100,debit:0,balance:110},
    {id:'OPENING',kind:'opening',credit:10,debit:0,balance:10}
  ]},pool={id:'POOL',owner:'SANKI',account:'ICICI Bank 0993',loanIds:['REC-LOAN'],events:[{id:'REC-LOAN',kind:'loan_received'},{id:'TR-BUSINESS',kind:'business_transfer'}]};
  const result=trail.build({...ledger,asOf:'2026-10-20'},pool);
  assert.deepEqual({opening:result.opening,loans:result.loanCredits,other:result.otherCredits,debits:result.totalDebits,closing:result.closing,difference:result.difference,loanUsed:result.loanUsed,loanRemaining:result.loanRemaining},{opening:10,loans:100,other:20,debits:80,closing:50,difference:0,loanUsed:50,loanRemaining:50});
  assert.deepEqual(result.movements.filter(row=>row.debit).map(row=>[row.id,row.purpose,row.loanFunded]),[['TR-BUSINESS','Verified transfer to SANKI',40],['EX-1/PAY-1','Recorded PERSONAL expense',10]]);
  assert.deepEqual(result.debitGroups.map(group=>[group.key,group.count,group.debit,group.loanFunded]),[['business_transfer',1,50,40],['personal_expense',1,30,10]]);
});

test('loan funds trail rejects a ledger that does not contain the saved loan receipt',()=>{
  assert.throws(()=>trail.build({balance:0,entries:[{id:'OPENING',kind:'opening',credit:0,debit:0,balance:0}]},{account:'ICICI Bank 0993',loanIds:['REC-MISSING'],events:[]}),/loan receipt was not found/i);
});
