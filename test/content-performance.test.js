'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('fs'),os=require('os'),path=require('path');
const {createStore}=require('../modules/content-production');
const owner={username:'boss',roles:['owner']};

test('lightweight content metadata follows saved revisions and deletion requests',t=>{
 const dir=fs.mkdtempSync(path.join(os.tmpdir(),'content-performance-')),file=path.join(dir,'content.json');
 t.after(()=>fs.rmSync(dir,{recursive:true,force:true}));
 const store=createStore({file,products:()=>[],shoots:()=>[],meta:()=>({ads:[],results:[]}),userSummary:username=>({username,roles:['content_team']})});
 assert.equal(store.revision(),0);
 const saved=store.save({revision:0,title:'Fast content',accounts:['Femme'],type:'UGC',productIds:[],shootStatus:'shot',editStatus:'pending'},owner);
 assert.equal(store.revision(),1);
 store.requestDeletion({revision:1,reason:'Duplicate preview'},owner,saved.id);
 assert.equal(store.revision(),2);
 assert.equal(store.deletionRequests(owner).requests[0].reason,'Duplicate preview');
 const external=JSON.parse(fs.readFileSync(file,'utf8'));
 external.revision=9;
 external.deleteRequests=[];
 fs.writeFileSync(file,JSON.stringify(external));
 assert.equal(store.revision(),9);
 assert.deepEqual(store.deletionRequests(owner).requests,[]);
});

test('content page uses one lightweight live check and avoids duplicate full reload polling',()=>{
 const source=fs.readFileSync(path.join(__dirname,'../public/content-production.js'),'utf8');
 assert.match(source,/api\('\/revision'\)/);
 assert.match(source,/\},10000\);/);
 assert.doesNotMatch(source,/\},2000\);/);
 assert.doesNotMatch(source,/setInterval\(\(\)=>\{if\(state[^\n]+load\(\);\},60000\)/);
});
