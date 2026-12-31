'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),os=require('node:os'),path=require('node:path'),express=require('express');
const {createStore,createRouter}=require('../modules/content-production'),{apiAllowedForUser}=require('../auth');
const owner={username:'boss',roles:['owner']},ayush={username:'ayush',roles:['content_team']};
async function fixture(t,picturesNeeded){
 const dir=fs.mkdtempSync(path.join(os.tmpdir(),'ayush-handoff-'));
 const store=createStore({file:path.join(dir,'content.json'),today:()=> '2026-12-30',products:()=>[],shoots:()=>[],meta:()=>({ads:[]}),userSummary:n=>n==='ayush'?ayush:owner});
 const {id}=store.scripts.save({revision:store.revision(),title:'Ayush handoff',accounts:['Femme','Fashion'],type:'UGC',priority:1,castMembers:[],models:[],briefStatus:'draft',brief:{body:'Complete scene for testing',picturesNeeded},videographer:'ayush'},owner);
 const app=express();app.use((req,res,next)=>{req.user=ayush;if(!apiAllowedForUser(ayush,req.path,req.method))return res.status(403).json({error:'API access denied'});next();});app.use(createRouter(store));
 const server=await new Promise(resolve=>{const s=app.listen(0,'127.0.0.1',()=>resolve(s));});
 t.after(async()=>{server.closeAllConnections();await new Promise(resolve=>server.close(resolve));fs.rmSync(dir,{recursive:true,force:true});});
 const base='http://127.0.0.1:'+server.address().port+'/api/content-production';
 const call=async(method,url,body)=>{const r=await fetch(base+url,{method,headers:{'Content-Type':'application/json'},body:body?JSON.stringify(body):undefined});return {status:r.status,body:await r.json()};};
 const shoot=async(extra={})=>{const s=store.scripts.detail(ayush,id).script;return call('POST','/scripts/'+id+'/shoot-status',{revision:store.revision(),expectedUpdatedAt:s.updatedAt,status:'done',shootDate:'2026-12-30',rawUrl:'',...(picturesNeeded?{photosUrl:'',expectedPhotosUrl:s.photosUrl}:{}),...extra});};
 const approve=()=>{const s=store.scripts.detail(owner,id).script;store.scripts.review({revision:store.revision(),fingerprint:s.fingerprint,expectedUpdatedAt:s.updatedAt,decision:'approved'},owner,id);};
 return {store,id,call,shoot,approve};
}
for(const picturesNeeded of [false,true])test('Ayush actual shoot-status route creates '+(picturesNeeded?'both entries':'video only')+' without links and without duplicates',async t=>{
 const {store,id,call,shoot,approve}=await fixture(t,picturesNeeded);
 assert.equal((await call('GET','/scripts')).body.canShoot,true);
 assert.equal((await shoot()).status,400);assert.equal(store.load().items.length,0);
 approve();const result=await shoot();assert.equal(result.status,200,JSON.stringify(result.body));
 const state=store.load();assert.equal(state.items.length,1);assert.equal(state.items[0].rawUrl,'');assert.equal(state.items[0].updatedBy,'ayush');assert.equal(state.items[0].scriptId,id);assert.ok(state.items[0].entryNumber);
 assert.equal((state.staticPosts||[]).length,picturesNeeded?1:0);if(picturesNeeded){assert.equal(state.staticPosts[0].rawUrl,'');assert.equal(state.staticPosts[0].sourceVideoId,state.items[0].id);assert.equal(state.staticPosts[0].sourceScriptId,id);}
 assert.equal((await call('GET','')).body.items.filter(i=>i.scriptId===id).length,1);
 assert.equal((await shoot()).status,200);assert.equal(store.load().items.length,1);assert.equal((store.load().staticPosts||[]).length,picturesNeeded?1:0);
 if(picturesNeeded){assert.equal((await shoot({rawUrl:'https://example.com/raw'})).status,400);assert.equal((await shoot({rawUrl:'https://example.com/raw',photosUrl:'https://example.com/photos'})).status,200);}
});
