'use strict';
const {test}=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),os=require('node:os'),path=require('node:path');
const dir=fs.mkdtempSync(path.join(os.tmpdir(),'samast-bank-movement-'));process.env.DATA_PATH=path.join(dir,'data.json');
const file=path.join(dir,'expenses.json');fs.writeFileSync(file,'{}');
for(const [name,value] of Object.entries({'orders.json':{orders:{}},'procurement.json':{pos:{}},'salary.json':{employees:{},salaryPayments:[]},'salary-samast.json':{employees:{},salaryPayments:[]}}))fs.writeFileSync(path.join(dir,name),JSON.stringify(value));
const {router}=require('../modules/expenses');
const route=router.stack.find(layer=>layer.route?.path==='/api/expenses/samast-bank-movement').route.stack[0].handle;
test.after(()=>fs.rmSync(dir,{recursive:true,force:true}));
test('live route reuses physical bank anchors, classifications and existing source payments without writing accounting data',()=>{
 const account='IndusInd Bank 7883',e=(id,nature,ledger,amount)=>({id,nature,ledger,particulars:id+' description',status:'paid',approvedAt:'2026-12-01',date:'2026-12-10',payments:[{id:'P1',account,date:'2026-12-10',amount}]});
 const store={expenses:{EX1:e('EX1','SAMAST','Repairs',1000),EX2:e('EX2','PERSONAL','Household',200),SAL:e('SAL','SAMAST','Salary',500),GST:e('GST','SAMAST','GST paid',300)},receipts:[{id:'REC1',account,nature:'SAMAST',date:'2026-12-10',amount:5000,source:'Rent'}],transfers:[{id:'TR1',fromAccount:account,toAccount:'ICICI Bank 0993',fromNature:'PERSONAL',toNature:'PERSONAL',nature:'PERSONAL',date:'2026-12-10',amount:700}],bankStatements:{[account]:{transactions:{},imports:[],reconciledThrough:'2026-11-30',lastReconciliation:{through:'2026-11-30',closingBalance:10000,reconciled:true}}}};
 const raw=JSON.stringify(store);fs.writeFileSync(file,raw);let status=200,result;route({query:{account,from:'2026-12-01',to:'2026-12-21'},user:{role:'owner',roles:['owner'],username:'owner',permissions:{}}},{status(value){status=value;return this;},json(value){result=value;}});
 assert.equal(status,200,JSON.stringify(result));assert.equal(result.opening,10000);assert.equal(result.closing,12300);assert.equal(result.totals.samast,1500);assert.equal(result.totals.personal,200);assert.equal(result.totals.transfers,700);assert.equal(result.totals.other,300);assert.equal(result.difference,0);assert.equal(fs.readFileSync(file,'utf8'),raw);
});

test('the real read-only reconciliation matcher supplies pending categories without finalizing or rewriting the store',()=>{
 const account='IndusInd Bank 7883',draftId='DRAFT-MATCH',reference='222799176305';
 const store={expenses:{'EX-00001':{id:'EX-00001',nature:'SAMAST',ledger:'Garbage Collection',vendor:'Existing vendor',particulars:'Garbage collection',status:'paid',approvedAt:'2026-12-01',date:'2026-12-10',payments:[{id:'PAY-001',account,date:'2026-12-10',amount:500,bankReference:reference}]}},receipts:[],transfers:[],bankStatements:{[account]:{transactions:{},imports:[],reconciledThrough:'2026-11-30',lastReconciliation:{through:'2026-11-30',closingBalance:10000,reconciled:true}}},bankReconciliationDrafts:{[draftId]:{id:draftId,nature:'SAMAST',account,createdAt:'2026-12-11T00:00:00Z',summary:{from:'2026-12-10',to:'2026-12-10',openingBalance:10000,closingBalance:9500,totalDebits:500,totalCredits:0,validated:true},transactions:[{date:'2026-12-10',description:'UPI/'+reference+'/DR/VENDOR',reference,debit:500,credit:0,balance:9500}],transactionOwnership:{'bank-0':{nature:'SAMAST',source:'manual'}},resolutions:{}}}};
 const raw=JSON.stringify(store);fs.writeFileSync(file,raw);let result,status=200;
 route({query:{account,from:'2026-12-01',to:'2026-12-21'},user:{role:'owner',roles:['owner'],username:'owner',permissions:{}}},{status(value){status=value;return this;},json(value){result=value;}});
 assert.equal(status,200,JSON.stringify(result));assert.equal(result.difference,0);assert.equal(result.closing,9500);assert.equal(result.groups.expenses[0]?.category,'Garbage Collection',JSON.stringify(result));assert.equal(result.groups.expenses[0]?.appReference,'EX-00001/PAY-001');assert.equal(result.statementReview.length,1);assert.equal(fs.readFileSync(file,'utf8'),raw);
});
