'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('fs'),os=require('os'),path=require('path');
const {createStore}=require('../modules/content-production');
const owner={username:'boss',roles:['owner']},shooter={username:'camera',roles:['content_team']};
const complete=()=>({hook:'Show the opening outfit',body:'Explain the fit',conclusion:'Visit the store',durationSeconds:30,location:'Store',noCharacters:true,roles:'',requirements:'None needed',cameraDirections:'Standard framing',subtitles:false,picturesNeeded:false,references:[],notes:'',outfitsNotApplicable:true,outfits:[]});
function fixture(t){const dir=fs.mkdtempSync(path.join(os.tmpdir(),'script-brief-'));t.after(()=>fs.rmSync(dir,{recursive:true,force:true}));const store=createStore({file:path.join(dir,'data.json'),today:()=> '2026-12-26',products:()=>[{id:'shirt',title:'Blue shirt',skus:['SHIRT-M','SHIRT-L']}],shoots:()=>[],meta:()=>({ads:[]}),userSummary:n=>[owner,shooter].find(u=>u.username===n)});const save=(b={},id)=>{const result=store.scripts.save({revision:store.revision(),title:'Shooting brief',priority:1,accounts:['Femme'],type:'UGC',castMembers:[],models:[],productIds:[],editor:'',videographer:'camera',briefStatus:'ready',brief:complete(),...b},owner,id);if((b.briefStatus||'ready')==='ready'&&!store.scripts.detail(owner,result.id).script.used)require('./content-script-approved-fixture').approve(store,result.id);return result;};return {store,save};}
test('incomplete drafts save without priority, accounts, body or a videographer but cannot begin shooting',t=>{const {store,save}=fixture(t);const {id}=save({priority:null,accounts:[],type:'',videographer:'',briefStatus:'draft',brief:{}});assert.equal(store.scripts.detail(owner,id).script.briefStatus,'draft');assert.equal(store.scripts.detail(owner,id).script.priority,null);assert.throws(()=>store.scripts.shootStatus({revision:store.revision(),status:'shooting'},shooter,id),/Ready to shoot/);assert.throws(()=>store.scripts.shootStatus({revision:store.revision(),status:'done',rawUrl:'https://example.com/raw'},shooter,id),/Ready to shoot/);assert.equal(store.load().items.length,0);});
test('ready handoff checks every mandatory parameter and treats No as a valid deliberate answer',t=>{const {save}=fixture(t);for(const field of ['hook','body','conclusion','durationSeconds','location','requirements','cameraDirections','subtitles','picturesNeeded'])assert.throws(()=>save({brief:{...complete(),[field]:null}}),e=>e.status===400,field);assert.throws(()=>save({accounts:[]}),/account/);assert.throws(()=>save({videographer:''}),/videographer/);assert.throws(()=>save({priority:null}),/priority/);assert.ok(save().id);});
test('characters need roles and selected models; outfits validate SKU and model assignment',t=>{const {save,store}=fixture(t);const b={...complete(),noCharacters:false,outfitsNotApplicable:false,outfits:[{productId:'shirt',model:'Mili',sku:'SHIRT-M'}],roles:'Mili plays a shopper'};assert.throws(()=>save({brief:b}),/selected models|Select the models|Assign outfits/);assert.throws(()=>save({models:['Mili'],brief:{...b,roles:''}}),/roles/);assert.throws(()=>save({models:['Mili'],brief:{...b,outfits:[{productId:'shirt',model:'Mili',sku:'OTHER'}]}}),/SKU/);const {id}=save({models:['Mili'],brief:b});assert.deepEqual(store.scripts.detail(owner,id).script.productIds,['shirt']);});
test('shoot completion keeps full brief for editor, requires a raw file and reuses the existing content row',t=>{const {save,store}=fixture(t),{id}=save({brief:{...complete(),references:['https://example.com/reference']}});store.scripts.shootStatus({revision:store.revision(),status:'done',rawUrl:'https://example.com/raw'},shooter,id);const first=store.load().items[0];assert.equal(first.scriptSnapshot.brief.durationSeconds,30);assert.equal(first.scriptSnapshot.brief.subtitles,false);assert.equal(first.shooter,'camera');assert.equal(first.rawUrl,'https://example.com/raw');assert.match(first.scriptSnapshot.script,/Final video duration/);assert.equal(store.scripts.detail(owner,id).script.used,true);store.scripts.shootStatus({revision:store.revision(),status:'done',rawUrl:'https://example.com/raw'},shooter,id);assert.equal(store.load().items.length,1);});
test('references reject unsafe links, ready drafts require authorized writers, and old scripts remain readable',t=>{const {save,store}=fixture(t);assert.throws(()=>save({brief:{...complete(),references:['javascript:alert(1)']}}),/reference/);assert.throws(()=>store.scripts.save({revision:0,brief:complete()},shooter),e=>e.status===403);const {id}=store.scripts.save({revision:0,title:'Old text',script:'Existing script text',priority:1,accounts:['Femme'],type:'UGC',castMembers:[]},owner);const old=store.scripts.detail(owner,id).script;assert.equal(old.script,'Existing script text');assert.equal(old.brief,null);assert.equal(old.briefStatus,'legacy');});

test('Pictures needed creates linked raw video and Current posts entries once; retry and link updates preserve both IDs',t=>{
 const {save,store}=fixture(t),brief={...complete(),picturesNeeded:true},{id}=save({brief});
 const done=extra=>store.scripts.shootStatus({revision:store.revision(),status:'done',...extra},shooter,id);
 assert.equal(store.staticPosts.view(owner).posts.length,0);
 const before=JSON.stringify(store.load());
 for(const body of [{},{rawUrl:'https://example.com/raw'},{rawUrl:'',photosUrl:'https://example.com/photos'},{rawUrl:'javascript:alert(1)',photosUrl:'https://example.com/photos'},{rawUrl:'https://example.com/raw',photosUrl:'ftp://example.com/photos'},{rawUrl:'https://example.com/raw',photosUrl:'https://user:pass@example.com/photos'}]){
  assert.throws(()=>done(body),e=>e.status===400);assert.equal(JSON.stringify(store.load()),before);
 }
 const result=done({rawUrl:'https://example.com/raw',photosUrl:'https://example.com/photos'});
 let state=store.load(),video=state.items[0],post=state.staticPosts[0];
 assert.equal(result.contentId,video.id);assert.equal(result.picturesPostId,post.id);
 assert.equal(video.rawUrl,'https://example.com/raw');assert.equal(post.rawUrl,'https://example.com/photos');
 assert.equal(post.sourceScriptId,id);assert.equal(post.sourceVideoId,video.id);assert.equal(post.sourceScriptNumber,state.scripts[0].scriptNumber);
 assert.equal(post.approval,'pending');assert.equal(post.finalUrl,'');assert.equal(video.editStatus,'pending');
 assert.equal(store.scripts.detail(owner,id).script.picturesPostId,post.id);assert.equal(store.scripts.detail(owner,id).script.used,true);
 done({});assert.equal(store.load().items.length,1);assert.equal(store.load().staticPosts.length,1);
 done({rawUrl:'https://example.com/raw-v2',photosUrl:'https://example.com/photos-v2'});
 state=store.load();assert.equal(state.items[0].id,video.id);assert.equal(state.staticPosts[0].id,post.id);
 assert.equal(state.items[0].rawUrl,'https://example.com/raw-v2');assert.equal(state.staticPosts[0].rawUrl,'https://example.com/photos-v2');
 save({brief:{...brief,notes:'New instructions'}},id);assert.equal(store.load().staticPosts.length,1);assert.equal(store.load().items.length,1);
});
test('Pictures No needs only raw video; changing a completed script to Yes waits for its photos link',t=>{
 const {save,store}=fixture(t),{id}=save();
 store.scripts.shootStatus({revision:store.revision(),status:'done',rawUrl:'https://example.com/raw'},shooter,id);
 assert.equal(store.staticPosts.view(owner).posts.length,0);
 save({brief:{...complete(),picturesNeeded:true}},id);
 assert.equal(store.staticPosts.view(owner).posts.length,0);
 assert.throws(()=>store.scripts.shootStatus({revision:store.revision(),status:'done'},shooter,id),/Photos \/ carousel link is required/);
 store.scripts.shootStatus({revision:store.revision(),status:'done',photosUrl:'https://example.com/photos'},shooter,id);
 assert.equal(store.staticPosts.view(owner).posts.length,1);
 save({brief:complete()},id);assert.equal(store.staticPosts.view(owner).posts.length,1);
});

test('calendar shooting suggestions exclude unfinished structured drafts until they are ready',t=>{const {save,store}=fixture(t),{id}=save({briefStatus:'draft',brief:{}});let s=store.load();s.postingCalendar=[{id:'slot',date:'2026-12-26',time:'11:00',account:'Femme',type:'UGC',contentId:''}];const requirement=require('../modules/content-calendar-requirements').requirements;let row=requirement(s,{start:'2026-12-26',days:1,account:'Femme'},'2026-12-26').rows.find(r=>r.category==='UGC');assert.equal(row.scriptsNeeded,1);assert.equal(row.scripts.length,0);save({},id);s={...store.load(),postingCalendar:s.postingCalendar};row=requirement(s,{start:'2026-12-26',days:1,account:'Femme'},'2026-12-26').rows.find(r=>r.category==='UGC');assert.equal(row.scriptsNeeded,0);assert.equal(row.scripts[0].id,id);});

test('Divya can add and edit script briefs without receiving POA planning or owner approval permission',t=>{const {store}=fixture(t),divya={username:'Divya',roles:['content_team']};assert.equal(store.scripts.view(divya).canEdit,true);const {id}=store.scripts.save({revision:store.revision(),title:'Divya draft',priority:null,accounts:[],type:'',castMembers:[],models:[],brief:{},briefStatus:'draft'},divya);const saved=store.scripts.detail(divya,id).script;store.scripts.save({...saved,title:'Divya amended',revision:store.revision()},divya,id);assert.equal(store.scripts.detail(owner,id).script.title,'Divya amended');assert.equal(store.view(divya).permissions.createPoa,false);assert.equal(store.view(divya).permissions.reviewVideo,false);assert.equal(store.scripts.view(shooter).canEdit,false);});

test('handoff updates preserve independent post edits and approval without creating another post',t=>{
 const {save,store}=fixture(t),brief={...complete(),picturesNeeded:true},{id}=save({brief});
 const done=b=>store.scripts.shootStatus({revision:store.revision(),status:'done',...b},shooter,id);
 done({rawUrl:'https://example.com/raw',photosUrl:'https://example.com/photos'});
 let post=store.load().staticPosts[0];
 store.staticPosts.save({...post,title:'Independent carousel title',format:'carousel',rawUrl:'https://example.com/photos-edited',finalUrl:'https://example.com/final',revision:store.revision()},owner,post.id);
 store.staticPosts.review({revision:store.revision(),approval:'approved',finalUrl:'https://example.com/final'},owner,post.id);
 save({brief:{...brief,notes:'Changed production notes'}},id);
 assert.equal(store.load().staticPosts[0].rawUrl,'https://example.com/photos-edited');
 done({});
 assert.equal(store.scripts.detail(owner,id).script.photosUrl,'https://example.com/photos-edited');
 done({photosUrl:'https://example.com/photos-new'});
 const posts=store.load().staticPosts;assert.equal(posts.length,1);assert.equal(posts[0].id,post.id);
 assert.equal(posts[0].rawUrl,'https://example.com/photos-new');assert.equal(posts[0].title,'Independent carousel title');
 assert.equal(posts[0].format,'carousel');assert.equal(posts[0].approval,'approved');assert.equal(posts[0].approvedFile,'https://example.com/final');
 const current=store.load(),before=JSON.stringify(current);
 assert.throws(()=>store.scripts.shootStatus({revision:current.revision-1,status:'done',rawUrl:'https://example.com/wrong'},shooter,id),e=>e.status===409);
 assert.equal(JSON.stringify(store.load()),before);
});
