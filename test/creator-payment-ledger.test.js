'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),os=require('node:os'),path=require('node:path');
const dir=fs.mkdtempSync(path.join(os.tmpdir(),'creator-ledger-'));process.env.DATA_PATH=path.join(dir,'data.json');process.env.CONTENT_PRODUCTION_PATH=path.join(dir,'content.json');
fs.writeFileSync(path.join(dir,'expenses.json'),JSON.stringify({expenses:{}}));
require.cache[require.resolve('../modules/telegram')]={id:require.resolve('../modules/telegram'),filename:require.resolve('../modules/telegram'),loaded:true,exports:{}};
const express=require('express'),{createStore,createRouter}=require('../modules/content-production'),expenses=require('../modules/expenses');
const owner={username:'gaganlambasanki',role:'owner',roles:['owner']},camera={username:'camera',role:'content_team',roles:['content_team']};
const store=createStore({today:()=> '2026-12-29',products:()=>[],shoots:()=>[],meta:()=>({ads:[]})});let server,base;
test.before(async()=>{const app=express();app.use(express.json());app.use((req,res,next)=>{req.user=req.headers['x-actor']==='team'?camera:owner;next();});app.use(createRouter(store));app.use(expenses.router);server=await new Promise(r=>{const s=app.listen(0,'127.0.0.1',()=>r(s));});base='http://127.0.0.1:'+server.address().port;});
test.after(async()=>{server.closeAllConnections();await new Promise(r=>server.close(r));fs.rmSync(dir,{recursive:true,force:true});});
async function call(method,url,body,actor='owner'){const r=await fetch(base+url,{method,headers:{'Content-Type':'application/json','x-actor':actor},body:body?JSON.stringify(body):undefined});return {status:r.status,...await r.json()};}
test('creator owner approval → proof-gated expense → approved ledger → idempotent partial/full payments',async()=>{
 const c=store.creators.creator({revision:store.revision(),name:'Local payment creator',kind:'freelance',pricing:'shoot',amount:1500,phone:'+919876543210'},owner).id;
 const script=store.scripts.save({revision:store.revision(),title:'Local brief',priority:1,accounts:['Femme'],type:'UGC',script:'Complete brief',castMembers:[],models:[]},owner).id;
 const booking=store.creators.save({revision:store.revision(),creatorId:c,scriptIds:[script],date:'2026-12-28',time:'11:00'},owner).id;
 const body={creatorBookingId:booking,nature:'SANKI',date:'2026-12-28',amount:1500,ledger:'Models Payment',type:'marketing',vendor:'Local payment creator',vendorPhone:'+919876543210',particulars:'Creator shoot',bill:'printed',billPhoto:'/invoice.jpg',paymentType:'Bank Transfer',paidAlready:false};
 assert.equal((await call('POST','/api/expenses',body)).status,400);
 require('./content-script-approved-fixture').approve(store,script);store.scripts.shootStatus({revision:store.revision(),status:'done'},camera,script);
 assert.equal((await call('POST','/api/content-production/creator-bookings/shoots/'+booking+'/approve-payment',{revision:store.revision()},'team')).status,403);
 assert.equal((await call('POST','/api/content-production/creator-bookings/shoots/'+booking+'/approve-payment',{revision:store.revision()})).status,200);
 const invalid=await call('POST','/api/expenses',{...body,billPhoto:''});assert.equal(invalid.status,400);
 const created=await call('POST','/api/expenses',body);assert.equal(created.status,200,created.error);assert.equal(created.expense.creatorBookingId,booking);const id=created.expense.id;
 assert.equal((await call('POST','/api/expenses',body)).status,409);
 assert.equal((await call('POST','/api/expenses/'+id+'/approve',{})).status,200);
 const pay={amount:500,account:'Services',paymentType:'Bank Transfer',paymentProof:'/proof.jpg',date:'2026-12-29',note:'Bank reference ABC',creatorPaymentKey:'test-payment-one'};
 assert.equal((await call('POST','/api/expenses/'+id+'/pay',{...pay,paymentProof:''})).status,400);
 const paid=await call('POST','/api/expenses/'+id+'/pay',pay);assert.equal(paid.status,200,paid.error);
 assert.equal((await call('POST','/api/expenses/'+id+'/pay',pay)).status,409);
 let linked=store.creators.view(owner).bookings.find(b=>b.id===booking);assert.equal(linked.finance.paid,500);assert.equal(linked.finance.due,1000);assert.equal(linked.finance.payments[0].account,'Services');
 assert.equal((await call('POST','/api/expenses/'+id+'/pay',{...pay,amount:1000,creatorPaymentKey:'test-payment-two'})).status,200);
 linked=store.creators.view(owner).bookings.find(b=>b.id===booking);assert.equal(linked.finance.expenseStatus,'paid');assert.equal(linked.finance.payments.length,2);
 const disk=JSON.parse(fs.readFileSync(path.join(dir,'expenses.json'),'utf8'));assert.equal(Object.values(disk.expenses).filter(e=>e.creatorBookingId===booking).length,1);assert.equal(disk.expenses[id].payments[0].paymentType,'Bank Transfer');
});

test('unpaid historical model packages keep their original expense link when approved from Creators',async()=>{
 const file=path.join(dir,'expenses.json'),a=JSON.parse(fs.readFileSync(file,'utf8'));
 a.modelCalendar={revision:0,contracts:[{id:'legacy-contract',name:'Legacy creator',kind:'day',month:'2026-12',amount:3000,includedShoots:1,expenseId:''}],shoots:[{id:'legacy-shoot',contractId:'legacy-contract',date:'2026-12-20',status:'completed'}]};fs.writeFileSync(file,JSON.stringify(a));
 const id='legacy:legacy-shoot';store.creators.approve({revision:store.revision()},owner,id);
 const result=await call('POST','/api/expenses',{creatorBookingId:id,modelCalendarContractId:'legacy-contract',nature:'SANKI',date:'2026-12-20',amount:3000,ledger:'Models Payment',type:'marketing',vendor:'Legacy creator',vendorPhone:'+919876543210',particulars:'Historical completed shoot',bill:'printed',billPhoto:'/legacy-invoice.jpg',paymentType:'Bank Transfer',paidAlready:false});
 assert.equal(result.status,200,result.error);
 const saved=JSON.parse(fs.readFileSync(file,'utf8'));assert.equal(saved.modelCalendar.contracts[0].expenseId,result.expense.id);assert.equal(saved.expenses[result.expense.id].creatorBookingId,'legacy-contract:legacy-contract');
 assert.equal(store.creators.view(owner).bookings.find(b=>b.id===id).finance.expenseId,result.expense.id);
});
