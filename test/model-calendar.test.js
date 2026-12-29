'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),os=require('node:os'),path=require('node:path');
const dir=fs.mkdtempSync(path.join(os.tmpdir(),'sanki-model-calendar-'));
process.env.DATA_PATH=path.join(dir,'data.json');
fs.writeFileSync(path.join(dir,'expenses.json'),JSON.stringify({expenses:{}}));
// Tests must not send notifications or read the production store.
require.cache[require.resolve('../modules/telegram')]={id:require.resolve('../modules/telegram'),filename:require.resolve('../modules/telegram'),loaded:true,exports:{}};
const express=require('express'),{router}=require('../modules/expenses'),{apiAllowedForUser}=require('../auth'),{financial,businessDate,buildCombinations}=require('../modules/model-calendar');
let server,base;
test.before(async()=>{const app=express();app.use(express.json());app.use((req,res,next)=>{const role=req.headers['x-test-role']||'owner';req.user={username:'model-calendar-test',role,roles:[role]};next()});app.use(router);server=await new Promise(resolve=>{const s=app.listen(0,'127.0.0.1',()=>resolve(s))});base='http://127.0.0.1:'+server.address().port;});
test.after(async()=>{if(server){server.closeAllConnections();await new Promise(r=>server.close(r))}fs.rmSync(dir,{recursive:true,force:true})});
async function call(method,url,body,role='owner'){const r=await fetch(base+url,{method,headers:{'Content-Type':'application/json','x-test-role':role},body:body?JSON.stringify(body):undefined});return {status:r.status,...await r.json()};}
async function get(){return call('GET','/api/model-calendar');}
async function book(overrides={}){const s=await get();return call('POST','/api/model-calendar/bookings',{revision:s.revision,date:'2026-09-11',contract:{name:'Test Model',instagram:'https://www.instagram.com/testmodel/',kind:'monthly',month:'2026-09',amount:20000,includedShoots:4},...overrides});}
function expenseBody(c){return {modelCalendarContractId:c.id,nature:'SANKI',date:'2026-09-11',ledger:'Models Payment',amount:c.amount,type:'marketing',vendor:c.name,vendorPhone:'+919876543210',particulars:'September model package',bill:'printed',billPhoto:'/test-bill.jpg',paymentType:'Cash',paidAlready:false};}
test('booking → linked expense → proof-gated partial and full payment → correction',async()=>{
 let s=await book();assert.equal(s.status,200);const c=s.contracts[0],shoot=s.shoots[0];assert.equal(c.finance.paid,0);assert.equal(c.finance.expenseStatus,'not_created');
 const beforeInvalid=JSON.parse(fs.readFileSync(path.join(dir,'expenses.json'),'utf8'));
 const noProof=expenseBody(c);delete noProof.billPhoto;const rejectedProof=await call('POST','/api/expenses',noProof);assert.equal(rejectedProof.status,400);assert.match(rejectedProof.error,/Bill photo is required/i);
 const noPhone=expenseBody(c);delete noPhone.vendorPhone;const rejectedPhone=await call('POST','/api/expenses',noPhone);assert.equal(rejectedPhone.status,400);assert.match(rejectedPhone.error,/valid vendor phone number/i);
 const afterInvalid=JSON.parse(fs.readFileSync(path.join(dir,'expenses.json'),'utf8'));assert.deepEqual(afterInvalid.expenses,beforeInvalid.expenses,'invalid input must not create an expense or payment');assert.deepEqual(afterInvalid.modelCalendar,beforeInvalid.modelCalendar,'invalid input must not link or advance the model package');
 const submitted=await call('POST','/api/expenses',expenseBody(c));assert.equal(submitted.status,200);const id=submitted.expense.id;
 assert.equal((await call('POST','/api/expenses',expenseBody(c))).status,409);
 const pay={amount:7500,account:'Services',paymentType:'Cash',paymentProof:'/test-pay.jpg',date:'2026-09-13'};
 assert.equal((await call('POST','/api/expenses/'+id+'/pay',pay)).status,400);
 assert.equal((await call('POST','/api/expenses/'+id+'/approve',{})).status,200);
 assert.equal((await call('POST','/api/expenses/'+id+'/pay',{amount:7500,account:'Counter Cash',paymentType:'Cash'})).status,400);
 const partial=await call('POST','/api/expenses/'+id+'/pay',pay);assert.equal(partial.status,200,partial.error);
 s=await get();let f=s.contracts.find(x=>x.id===c.id).finance;assert.equal(f.paid,7500);assert.equal(f.due,12500);assert.equal(f.covered,1);assert.equal(f.paymentStatus,'partially_paid');assert.equal(s.shoots.find(x=>x.id===shoot.id).status,'scheduled');
 assert.equal((await call('POST','/api/model-calendar/contracts/'+c.id+'/unlink-expense',{revision:s.revision})).status,400);
 assert.equal((await call('POST','/api/expenses/'+id+'/pay',{...pay,amount:12500})).status,200);
 f=(await get()).contracts.find(x=>x.id===c.id).finance;assert.equal(f.covered,4);assert.equal(f.paymentStatus,'paid');
 assert.equal((await call('DELETE','/api/expenses/'+id+'/payments/PAY-002',{reason:'Test correction'})).status,200);
 f=(await get()).contracts.find(x=>x.id===c.id).finance;assert.equal(f.covered,1);assert.equal(f.due,12500);
 const disk=JSON.parse(fs.readFileSync(path.join(dir,'expenses.json'),'utf8'));assert.equal(disk.modelCalendar.contracts[0].expenseId,id);assert.equal(disk.expenses[id].modelCalendarContractId,c.id);assert.equal(Object.values(disk.expenses).filter(e=>e.modelCalendarContractId===c.id).length,1);
});
test('calendar rejects unauthorized access, invalid dates, overbooking and stale changes',async()=>{
 for(const role of ['claimant','sales','inventory','samast_accounting'])assert.equal((await call('GET','/api/model-calendar',undefined,role)).status,403);
 assert.equal((await book({date:'2026-09-10'})).status,400);assert.equal((await book({date:'2026-09-31'})).status,400);assert.equal((await book({date:'2026-10-01'})).status,400);
 let s=await book({contract:{name:'Single Model',kind:'day',month:'2026-09',amount:5000}});const c=s.contracts.at(-1),shoot=s.shoots.at(-1),old=s.revision;
 assert.equal((await call('POST','/api/model-calendar/bookings',{revision:old,date:'2026-09-14',contractId:c.id})).status,400);
 s=await call('POST','/api/model-calendar/shoots/'+shoot.id,{revision:old,date:shoot.date,status:'cancelled'});assert.equal(s.status,200);
 assert.equal((await call('POST','/api/model-calendar/bookings',{revision:old,date:'2026-09-14',contractId:c.id})).status,409);
 assert.equal((await call('POST','/api/model-calendar/bookings',{revision:s.revision,date:'2026-09-14',contractId:c.id})).status,200);
});
test('existing expense links preserve accounting records and reject duplicate allocation',async()=>{
 let s=await book({contract:{name:'Existing Model',kind:'monthly',month:'2026-09',amount:10000,includedShoots:2}}),c=s.contracts.at(-1);const b=expenseBody(c);delete b.modelCalendarContractId;const e=(await call('POST','/api/expenses',b)).expense;
 s=await call('POST','/api/model-calendar/contracts/'+c.id+'/link-expense',{revision:s.revision,expenseId:e.id});assert.equal(s.status,200);
 const c2=(await book({contract:{name:'Duplicate Model',kind:'monthly',month:'2026-09',amount:10000,includedShoots:2}})).contracts.at(-1);s=await get();assert.equal((await call('POST','/api/model-calendar/contracts/'+c2.id+'/link-expense',{revision:s.revision,expenseId:e.id})).status,409);
 assert.equal((await call('POST','/api/model-calendar/contracts/'+c.id,{revision:s.revision,...c,amount:12000})).status,400);
 const bad={...expenseBody(c2),nature:'PERSONAL'};assert.equal((await call('POST','/api/expenses',bad)).status,400);
 const deniedClaimant=await call('POST','/api/expenses',{...expenseBody(c2),date:businessDate()},'claimant');assert.equal(deniedClaimant.status,403);assert.match(deniedClaimant.error,/cannot create, link or change expenses and payments/i);
});
test('excluded and rejected expenses cannot make models appear paid',()=>{
 const c={expenseId:'EX-1',amount:10000,includedShoots:4};for(const e of [{status:'rejected',nature:'SANKI'},{status:'paid',nature:'PERSONAL'},{status:'paid',nature:'SANKI',accountingExcluded:true}]){const f=financial({expenses:{'EX-1':{...e,amount:10000,paidAmount:10000}}},c);assert.equal(f.paid,0);assert.ok(f.warning)}
});

test('future shoots accept advance payment but cannot be completed early',async()=>{
 let s=await get();s=await call('POST','/api/model-calendar/bookings',{revision:s.revision,date:'2099-12-20',contract:{name:'Future Model',kind:'day',month:'2099-12',amount:5000}});assert.equal(s.status,200);
 const c=s.contracts.at(-1),shoot=s.shoots.at(-1);assert.equal(shoot.status,'scheduled');
 const early=await call('POST','/api/model-calendar/shoots/'+shoot.id,{revision:s.revision,date:shoot.date,status:'completed',notes:'Too early'});assert.equal(early.status,400);assert.match(early.error,/future shoot/i);
 const submitted=await call('POST','/api/expenses',expenseBody(c));assert.equal(submitted.status,200);const id=submitted.expense.id;
 assert.equal((await call('POST','/api/expenses/'+id+'/approve',{})).status,200);
 const advance=await call('POST','/api/expenses/'+id+'/pay',{amount:5000,account:'Services',paymentType:'Cash',paymentProof:'/advance.jpg',date:businessDate()});assert.equal(advance.status,200,advance.error);
 s=await get();assert.equal(s.shoots.find(x=>x.id===shoot.id).status,'scheduled');assert.equal(s.contracts.find(x=>x.id===c.id).finance.paymentStatus,'paid');
});

test('cancelled packages reject financial changes and only unused cancelled shoots can be removed',async()=>{
 let s=await get();s=await call('POST','/api/model-calendar/bookings',{revision:s.revision,date:'2099-11-10',contract:{name:'Cancelled Model',kind:'day',month:'2099-11',amount:2500}});const c=s.contracts.at(-1),shoot=s.shoots.at(-1);
 assert.equal((await call('DELETE','/api/model-calendar/shoots/'+shoot.id,{revision:s.revision})).status,400);
 const availableBody=expenseBody(c);delete availableBody.modelCalendarContractId;const available=await call('POST','/api/expenses',availableBody);assert.equal(available.status,200);
 s=await call('POST','/api/model-calendar/shoots/'+shoot.id,{revision:s.revision,date:shoot.date,status:'cancelled',notes:'Shoot cancelled'});assert.equal(s.status,200);
 assert.equal((await call('POST','/api/model-calendar/contracts/'+c.id,{revision:s.revision,...c})).status,400);
 assert.equal((await call('POST','/api/model-calendar/contracts/'+c.id+'/link-expense',{revision:s.revision,expenseId:available.expense.id})).status,400);
 assert.equal((await call('POST','/api/expenses',expenseBody(c))).status,400);
 const removed=await call('DELETE','/api/model-calendar/shoots/'+shoot.id,{revision:s.revision});assert.equal(removed.status,200);assert.equal(removed.shoots.some(x=>x.id===shoot.id),false);assert.equal(removed.contracts.some(x=>x.id===c.id),false);

 s=await get();s=await call('POST','/api/model-calendar/bookings',{revision:s.revision,date:'2099-10-10',contract:{name:'Audited Cancellation',kind:'day',month:'2099-10',amount:3000}});const linked=s.contracts.at(-1),linkedShoot=s.shoots.at(-1),created=await call('POST','/api/expenses',expenseBody(linked));assert.equal(created.status,200);
 s=await get();s=await call('POST','/api/model-calendar/shoots/'+linkedShoot.id,{revision:s.revision,date:linkedShoot.date,status:'cancelled',notes:'Cancelled after expense'});assert.equal(s.status,200);
 const blocked=await call('DELETE','/api/model-calendar/shoots/'+linkedShoot.id,{revision:s.revision});assert.equal(blocked.status,400);assert.match(blocked.error,/linked expense/i);
});

test('calendar UI hides package and financial actions for cancelled packages',()=>{
 const ui=fs.readFileSync(path.join(__dirname,'../public/model-calendar.js'),'utf8'),html=fs.readFileSync(path.join(__dirname,'../public/model-calendar.html'),'utf8');
 assert.match(ui,/const actions=cancelled\?'':/);assert.match(ui,/No expense or payment is due for this cancelled package/);assert.match(ui,/completed\.disabled=future/);assert.match(html,/Remove cancelled shoot/);
});

test('central auth gate protects the model API',()=>{for(const role of ['owner','admin','accounting'])assert.equal(apiAllowedForUser({roles:[role]},'/api/model-calendar'),true);for(const role of ['claimant','sales','samast_accounting'])assert.equal(apiAllowedForUser({roles:[role]},'/api/model-calendar/bookings'),false);});

test('Model Calendar role manages bookings and views payments without expense authority',async()=>{
 const role='model_calendar',user={roles:[role]},authUsers=require('../modules/auth-users');
 assert.equal(authUsers.landingFor(role),'/content-production.html');
 assert.equal(authUsers.landingForUser({username:'coordinator',role,roles:[role]}),'/content-production.html');
 assert.equal(authUsers.roleCanAccessPath(role,'/model-calendar.html'),true);
 assert.equal(authUsers.roleCanAccessPath(role,'/expenses.html'),false);
 assert.equal(apiAllowedForUser(user,'/api/model-calendar/bookings'),true);
 for(const endpoint of ['/api/expenses','/api/expenses/EX-1/pay','/api/expenses/EX-1/approve','/api/admin/users'])assert.equal(apiAllowedForUser(user,endpoint),false);
 let s=await call('GET','/api/model-calendar',undefined,role);assert.equal(s.status,200);assert.equal(s.permissions.canManageExpenses,false);
 const contract={name:'Coordinator Model',kind:'monthly',month:'2026-09',amount:12000,includedShoots:3};
 s=await call('POST','/api/model-calendar/bookings',{revision:s.revision,date:'2026-09-18',contract},role);assert.equal(s.status,200);
 const c=s.contracts.at(-1),shoot=s.shoots.at(-1);
 s=await call('POST','/api/model-calendar/contracts/'+c.id,{...contract,amount:15000,revision:s.revision},role);assert.equal(s.status,200);assert.equal(s.contracts.at(-1).amount,15000);
 s=await call('POST','/api/model-calendar/shoots/'+shoot.id,{revision:s.revision,date:'2026-09-19',status:'completed',notes:'Shoot done'},role);assert.equal(s.status,200);const completed=s.shoots.find(x=>x.id===shoot.id);assert.equal(completed.completedBy,'model-calendar-test');assert.ok(completed.completedAt);assert.deepEqual(completed.statusHistory.at(-1).from,'scheduled');
 for(const action of ['link-expense','unlink-expense'])assert.equal((await call('POST','/api/model-calendar/contracts/'+c.id+'/'+action,{revision:s.revision,expenseId:'EX-00001'},role)).status,403);
 assert.equal((await call('POST','/api/expenses',expenseBody({...c,amount:15000}),role)).status,403);
 assert.equal((await get()).permissions.canManageExpenses,true);
 const created=await call('POST','/api/expenses',expenseBody({...c,amount:15000}));assert.equal(created.status,200);
 const id=created.expense.id;
 assert.equal((await call('POST','/api/expenses/'+id+'/approve',{})).status,200);
 const rolePayment=await call('POST','/api/expenses/'+id+'/pay',{amount:5000,account:'Services',paymentType:'Cash',paymentProof:'/test-pay.jpg',date:'2026-09-19'});assert.equal(rolePayment.status,200,rolePayment.error);
 s=await call('GET','/api/model-calendar',undefined,role);const linked=s.contracts.find(x=>x.id===c.id);assert.equal(linked.finance.paid,5000);assert.equal(linked.finance.due,10000);
 assert.equal((await call('POST','/api/model-calendar/contracts/'+c.id,{...contract,amount:16000,revision:s.revision},role)).status,400);
});

test('shoot planner prioritises unshot combinations and prevents model and pair repetition',()=>{
 const product=(id,kind,designId,updatedAt,colour)=>({id,handle:id,title:id,kind,designId,updatedAt,colour,image:'/'+id+'.jpg',category:kind,totalQty:1,skus:[id]});
 const products=[product('new-top','upper','TOP-NEW','2026-10-10','White'),product('new-top-blue','upper','TOP-NEW','2026-10-09','Blue'),product('old-top','upper','TOP-OLD','2026-09-01','Pink'),product('new-trouser','lower','LOWER-NEW','2026-10-09','Black'),product('old-trouser','lower','LOWER-OLD','2026-08-01','Blue'),product('used-top-colour','upper','TOP-USED','2026-10-11','Blue'),product('used-lower','lower','LOWER-USED','2026-10-11','Grey')];
 const history=[{modelName:'Model A',status:'shot',upper:products[5],lower:products[6]}];
 const result=buildCombinations(products,history,'Model A',2);
 assert.equal(result.length,2);assert.equal(result[0].upper.id,'new-top');assert.equal(result[0].lower.id,'new-trouser');assert.equal(new Set(result.map(row=>row.upper.designId)).size,result.length);assert.ok(result.every(row=>row.upper.designId!=='TOP-USED'&&row.lower.designId!=='LOWER-USED'));
 const otherModel=buildCombinations(products,history,'Model B',3);assert.ok(otherModel.every(row=>!(row.upper.id==='used-top-colour'&&row.lower.id==='used-lower')));
});

test('shoot planner UI stays limited to model, date and combination count with zoomable images',()=>{
 const html=fs.readFileSync(path.join(__dirname,'../public/model-calendar.html'),'utf8'),ui=fs.readFileSync(path.join(__dirname,'../public/shoot-planner.js'),'utf8');
 assert.match(html,/id="plannerModel"/);assert.match(html,/id="plannerDate"/);assert.match(html,/id="plannerCount"/);assert.match(html,/id="imageDialog"/);assert.match(ui,/Create combinations|Building unused combinations/);assert.match(ui,/data-zoom/);assert.match(ui,/Confirm &amp; assign/);assert.match(ui,/Mark shot/);
});
