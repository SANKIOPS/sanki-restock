'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),express=require('express'),fs=require('node:fs'),os=require('node:os'),path=require('node:path');
const {createStore,createRouter}=require('../modules/content-production'),{apiAllowedForUser}=require('../auth');
const dir=fs.mkdtempSync(path.join(os.tmpdir(),'creator-coordinator-')),owner={username:'boss',roles:['owner']},coordinator={username:'coordinator',roles:['model_calendar']},store=createStore({file:path.join(dir,'content.json'),today:()=> '2026-12-29',products:()=>[],shoots:()=>[],meta:()=>({ads:[]}),creatorAccounts:()=>({})});let server,base;
test.before(async()=>{const app=express();app.use(express.json());app.use((req,res,next)=>{req.user=coordinator;if(!apiAllowedForUser(coordinator,req.path,req.method))return res.status(403).json({success:false});next();});app.use(createRouter(store));server=await new Promise(r=>{const s=app.listen(0,'127.0.0.1',()=>r(s));});base='http://127.0.0.1:'+server.address().port;});
test.after(async()=>{server.closeAllConnections();await new Promise(r=>server.close(r));fs.rmSync(dir,{recursive:true,force:true});});
async function call(method,path,b){const r=await fetch(base+'/api/content-production'+path,{method,headers:{'Content-Type':'application/json'},body:b?JSON.stringify(b):undefined});return {status:r.status,...await r.json()};}
test('calendar-only coordinators can load the portal, select scripts and book without approvals or content writes',async()=>{
 const c=store.creators.creator({revision:store.revision(),name:'Coordinator creator',kind:'freelance',pricing:'shoot',amount:1500},owner).id;
 const script=store.scripts.save({revision:store.revision(),title:'Read-only brief',priority:1,accounts:['Femme'],type:'UGC',script:'Visible instructions',models:[],castMembers:[]},owner).id;
 for(const p of ['','/catalogue','/view-users','/scripts','/scripts/'+script,'/posting-calendar','/creator-bookings'])assert.equal((await call('GET',p)).status,200,p);
 const portal=await call('GET','');assert.equal(portal.permissions.bookingOnly,true);assert.deepEqual(portal.items,[]);
 const booking=await call('POST','/creator-bookings/shoots',{revision:store.revision(),creatorId:c,scriptIds:[script],date:'2026-12-29',time:'12:00'});assert.equal(booking.status,200,booking.error);
 assert.equal((await call('POST','/creator-bookings/shoots/'+booking.id+'/approve-payment',{revision:store.revision()})).status,403);
 assert.equal((await call('POST','/scripts/'+script+'/shoot-status',{revision:store.revision(),status:'done'})).status,403);
 assert.equal((await call('POST','/items',{})).status,403);
 const malformed=await call('POST','/creator-bookings/shoots',{revision:store.revision(),creatorId:c,scriptIds:{}});assert.equal(malformed.status,400);
});
