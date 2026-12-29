'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),os=require('node:os'),path=require('node:path');
const {createStore}=require('../modules/content-production');
const owner={username:'boss',roles:['owner']},camera={username:'camera',roles:['content_team']};
function fixture(t,pictures=true){
 const dir=fs.mkdtempSync(path.join(os.tmpdir(),'deferred-shoot-'));t.after(()=>fs.rmSync(dir,{recursive:true,force:true}));
 const store=createStore({file:path.join(dir,'data.json'),today:()=> '2026-12-29',products:()=>[],shoots:()=>[],meta:()=>({ads:[]}),userSummary:n=>[owner,camera].find(u=>u.username===n)});
 const {id}=store.scripts.save({revision:store.revision(),title:'Deferred upload',accounts:['Femme'],type:'UGC',priority:1,castMembers:[],models:[],briefStatus:'draft',brief:{body:'Approved shoot brief',picturesNeeded:pictures}},owner);
 require('./content-script-approved-fixture').approve(store,id);
 const done=b=>store.scripts.shootStatus({revision:store.revision(),status:'done',...b},camera,id);
 const files=b=>{const item=store.load().items[0];return store.saveFiles({revision:store.revision(),expected:{rawUrl:item.rawUrl||'',finalUrl:item.finalUrl||''},rawUrl:item.rawUrl||'',finalUrl:item.finalUrl||'',...b},camera,item.id);};
 return {store,id,done,files};
}
function unchanged(store,fn,pattern){const before=JSON.stringify(store.load());assert.throws(fn,pattern);assert.equal(JSON.stringify(store.load()),before);}
test('Shoot done without links creates both outputs, marks Used, and remains idempotent',t=>{
 const {store,id,done}=fixture(t);done({});let s=store.load();
 assert.equal(s.items.length,1);assert.equal(s.staticPosts.length,1);assert.equal(s.items[0].rawUrl,'');assert.equal(s.staticPosts[0].rawUrl,'');
 assert.equal(s.staticPosts[0].sourceScriptId,id);assert.equal(s.staticPosts[0].sourceVideoId,s.items[0].id);assert.equal(s.scripts[0].used,true);
 const ids=[s.items[0].id,s.staticPosts[0].id];done({rawUrl:'',photosUrl:''});s=store.load();
 assert.deepEqual([s.items[0].id,s.staticPosts[0].id],ids);assert.equal(s.items.length,1);assert.equal(s.staticPosts.length,1);
 unchanged(store,()=>done({rawUrl:'https://example.com/raw'}),/Photos \/ carousel link is required/);
 done({rawUrl:'https://example.com/raw',photosUrl:'https://example.com/photos'});
 assert.equal(store.load().staticPosts[0].rawUrl,'https://example.com/photos');
});
test('Pictures No allows Shoot done and independent raw upload without a post',t=>{
 const {store,done,files}=fixture(t,false);done({});assert.equal(store.load().items.length,1);assert.equal((store.load().staticPosts||[]).length,0);
 files({rawUrl:'https://example.com/raw'});assert.equal(store.load().items[0].rawUrl,'https://example.com/raw');assert.equal((store.load().staticPosts||[]).length,0);
});
test('dashboard files require photos with raw, sync both entries atomically, and accept a previously saved photos link',t=>{
 const {store,id,done,files}=fixture(t);done({});
 unchanged(store,()=>files({rawUrl:'https://example.com/raw'}),/photos \/ carousel link/);
 unchanged(store,()=>files({rawUrl:'https://example.com/raw',photosUrl:'javascript:alert(1)'}),/http or https/);
 files({rawUrl:'https://example.com/raw',photosUrl:'https://example.com/photos',expectedPhotosUrl:''});
 const s=store.load(),video=s.items[0],post=s.staticPosts[0];
 assert.equal(video.rawUrl,'https://example.com/raw');assert.equal(post.rawUrl,'https://example.com/photos');assert.equal(s.scripts[0].photosUrl,post.rawUrl);
 const ui=store.view(camera).items.find(i=>i.id===video.id);assert.equal(ui.picturesNeeded,true);assert.equal(ui.photosUrl,post.rawUrl);
 store.staticPosts.save({...post,rawUrl:'https://example.com/updated-photos',revision:store.revision()},camera,post.id);
 unchanged(store,()=>files({rawUrl:'https://example.com/new-raw',photosUrl:'https://example.com/stale',expectedPhotosUrl:'https://example.com/photos'}),e=>e.status===409);
 files({rawUrl:'https://example.com/new-raw'});
 assert.equal(store.scripts.detail(camera,id).script.photosUrl,'https://example.com/updated-photos');
 assert.equal(store.load().staticPosts.length,1);assert.equal(store.load().items.length,1);
 done({rawUrl:'https://example.com/script-raw'});assert.equal(store.load().staticPosts[0].rawUrl,'https://example.com/updated-photos');
});
test('full dashboard row saves cannot bypass the paired-link rule; unrelated changes remain allowed',t=>{
 const {store,done}=fixture(t);done({});const item=store.load().items[0];
 const patch=b=>store.save({...item,...b,revision:store.revision()},camera,item.id);
 unchanged(store,()=>patch({rawUrl:'https://example.com/raw'}),/photos \/ carousel link/);
 patch({title:'Renamed without files'});assert.equal(store.load().items[0].title,'Renamed without files');
 patch({rawUrl:'https://example.com/raw',photosUrl:'https://example.com/photos'});
 assert.equal(store.load().staticPosts[0].rawUrl,'https://example.com/photos');assert.equal(store.load().items.length,1);
});
test('photos can be provided before raw footage and later raw upload uses that link',t=>{
 const {store,done,files}=fixture(t);done({photosUrl:'https://example.com/photos'});
 assert.equal(store.load().items[0].rawUrl,'');assert.equal(store.load().staticPosts[0].rawUrl,'https://example.com/photos');
 files({rawUrl:'https://example.com/raw'});assert.equal(store.load().items[0].rawUrl,'https://example.com/raw');
});
