'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('fs'),os=require('os'),path=require('path'),express=require('express'),sharp=require('sharp');
const {createPurchaseImageReview,listingTypes,reviewImages}=require('../modules/purchase-image-review');
const {canAccessPurchase}=require('../modules/image-review-access');
test('purchase reuses originals, queues five views, revises only comments, and approves into its own PO without posting',async t=>{
 const root=fs.mkdtempSync(path.join(os.tmpdir(),'purchase-images-')),png=await sharp({create:{width:80,height:100,channels:3,background:'#654321'}}).png().toBuffer();
 const refs=new Map([['front',png],['back',png]]);
 let store={pos:{'PO-1':{id:'PO-1',status:'received',line:'casuals',vendor:'VENDOR',lines:[{key:'shirt|brown',sku:'SKU-S',sizeLabel:'S',qty:3,perPcsYuan:50},{key:'shirt|brown',sku:'SKU-M',sizeLabel:'M',qty:2,perPcsYuan:55}],backRefs:{'shirt|brown':'back'}}}};
 const initial=structuredClone(store.pos['PO-1']);let saves=0;
 const group=()=>({key:'shirt|brown',colour:'Brown',productType:'Shirt',designName:'Shirt',audience:'Women',photoUrl:'front'});
 const app=express();app.use(express.json());app.use((req,res,next)=>{req.user={roles:[req.headers['x-role']||'owner'],username:'tester'};next();});app.use(createPurchaseImageReview({root,loadStore:()=>structuredClone(store),saveStore:s=>{saves++;store=structuredClone(s);},newGroupsOf:async()=>[group()],studioSourceGroup:()=>group(),readPhoto:url=>refs.has(url)?{buf:refs.get(url),mime:'image/png'}:null,savePhoto:(buf,ext)=>{const file=path.join(root,'saved-'+refs.size+ext);fs.writeFileSync(file,buf);const url='saved-'+refs.size;refs.set(url,buf);return{url};},locked:p=>['posted','posting_partial'].includes(p.status),assertIdle:()=>{},normalizeStyling:s=>s||{},sourceFingerprint:g=>JSON.stringify(g),groupKey:l=>l.key}));
 const server=app.listen(0,'127.0.0.1');await new Promise(r=>server.once('listening',r));t.after(()=>{server.closeAllConnections();server.close();fs.rmSync(root,{recursive:true,force:true});});const base='http://127.0.0.1:'+server.address().port+'/api/purchase-image-review';
 let item=(await(await fetch(base+'/catalogue?poId=PO-1')).json()).items[0];assert.equal(saves,0);assert.equal(item.review.originals.length,2);assert.deepEqual(item.variants.map(v=>v.sku),['SKU-S','SKU-M']);
 assert.equal((await fetch('http://127.0.0.1:'+server.address().port+item.review.originals[0].url,{headers:{'x-role':'image_reviewer'}})).status,200);
 async function post(action,extra={},role='owner'){const r=await fetch(base+'/items/'+item.id+'/'+action,{method:'POST',headers:{'Content-Type':'application/json','x-role':role},body:JSON.stringify({revision:item.review.revision,fingerprint:item.fingerprint,jobId:item.review.job?.id,lease:item.review.job?.lease,...extra})});const b=await r.json();if(b.item)item=b.item;return{status:r.status,...b};}
 assert.equal((await post('queue',{recreateAll:true},'image_reviewer')).status,200);assert.deepEqual(item.review.job.outputViews,['front','detail','angle','back','product']);
 const packet=await(await fetch(base+'/items/'+item.id+'/packet')).json();assert.deepEqual(Buffer.from(packet.originals[0].base64,'base64'),png);assert.equal(packet.stylingStandard.primaryGender,'Women');assert.equal(packet.stylingReferences.length,1);assert.equal(packet.stylingReferences[0].file,'women-approved.png');
 assert.equal((await post('claim',{},'image_reviewer')).status,403);assert.equal((await post('claim')).status,200);
 async function upload(view){const f=new FormData();for(const [k,v]of Object.entries({kind:'proposal',view,revision:item.review.revision,fingerprint:item.fingerprint,jobId:item.review.job.id,lease:item.review.job.lease}))f.append(k,v);f.append('image',new Blob([png]),'photo.png');const r=await fetch(base+'/items/'+item.id+'/photos',{method:'POST',body:f}),b=await r.json();if(b.item)item=b.item;assert.equal(r.status,200,JSON.stringify(b));}
 for(const v of ['front','detail','angle','back','product'])await upload(v);
 await post('complete',{qa:'Construction, colours, seams, model and all views checked'});
 const kept=item.review.proposals.filter(p=>p.view!=='detail').map(p=>p.id);assert.equal((await post('revise',{viewFeedback:{detail:'Tighter pocket detail'}})).status,200);assert.deepEqual(item.review.proposals.map(p=>p.id),kept);
 await post('claim');await upload('detail');await post('complete',{qa:'Detail rechecked against original'});
 assert.equal((await post('publish',{},'image_reviewer')).status,403);assert.equal((await post('publish')).status,200);assert.equal(item.status,'published');
 const po=store.pos['PO-1'];assert.deepEqual(po.lines,initial.lines);assert.equal(po.status,'received');assert.equal(po.vendor,initial.vendor);assert.equal(po.aiImages['shirt|brown'].length,5);assert.ok(po.aiImages['shirt|brown'].every(i=>i.approved));
 assert.deepEqual(listingTypes(po,group(),['front']),['model-front','detail','model-side','model-back','front']);assert.deepEqual(reviewImages(po,'shirt|brown',po.aiImages['shirt|brown']).map(i=>i.reviewView),['front','detail','angle','back','product']);
 po.purchaseImageReview['shirt|brown'].status='queued';assert.throws(()=>reviewImages(po,'shirt|brown',po.aiImages['shirt|brown']),/Approve all five/);
 // A changed original invalidates prior ready/approved work and cannot be silently claimed.
 refs.set('front',await sharp(png).negate().png().toBuffer());item=(await(await fetch(base+'/items/'+item.id)).json()).item;assert.equal(item.status,'website_changed');
 store.pos['PO-1'].status='posted';assert.equal((await post('queue',{recreateAll:true})).status,404);
});
test('purchase image roles do not gain purchase, stock, finance, worker or publication access',()=>{
 for(const role of ['image_reviewer','procurement','inventory']){
  const user={roles:[role]};assert.ok(canAccessPurchase(user,'/api/purchase-image-review/catalogue'));assert.ok(canAccessPurchase(user,'/api/purchase-image-review/items/id/queue','POST'));
  for(const action of ['claim','publish','complete'])assert.equal(canAccessPurchase(user,'/api/purchase-image-review/items/id/'+action,'POST'),false);
  assert.equal(canAccessPurchase(user,'/api/procurement/commit','POST'),false);
 }
 assert.equal(canAccessPurchase({roles:['sales']},'/api/purchase-image-review/catalogue'),false);
});
test('Prashant can review and queue purchase images without owner-only worker or approval powers',()=>{
 const user={username:' Prashant ',roles:['claimant']};
 assert.equal(canAccessPurchase(user,'/api/purchase-image-review/catalogue'),true);
 assert.equal(canAccessPurchase(user,'/api/purchase-image-review/items/id/queue','POST'),true);
 for(const action of ['claim','publish','complete']){
  assert.equal(canAccessPurchase(user,'/api/purchase-image-review/items/id/'+action,'POST'),false,action);
 }
});
