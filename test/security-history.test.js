'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),os=require('node:os'),path=require('node:path');
const history=require('../modules/security-history');
const day='2026-12-23',start=Date.parse(day+'T00:00:00+05:30');
function fixture(t,rows){const dir=fs.mkdtempSync(path.join(os.tmpdir(),'security-history-'));t.after(()=>fs.rmSync(dir,{recursive:true,force:true}));const file=path.join(dir,'log.jsonl');fs.writeFileSync(file,rows.map(r=>JSON.stringify(r)).join('\n')+'\n');return file;}
const event=(extra={})=>{const row={at:new Date(start+3600000).toISOString(),username:'prashant',action:'APP_ACTIVITY',method:'GET',path:'/api/expenses/photo/synthetic.jpeg',userAgent:'Synthetic iPhone Safari',...extra};if(row.action!=='APP_ACTIVITY'){delete row.method;delete row.path;}return row;};
test('default security view excludes image loading, preserving files and exact employee/date filters',t=>{
 const file=fixture(t,[event(),event({action:'LOGIN_SUCCESS'}),event({username:'shivam',action:'LOGIN_SUCCESS'}),event({at:new Date(start+86400000).toISOString(),action:'LOGIN_SUCCESS'})]);
 const filtered=history.page(file,{username:'prashant',day,view:'security'});assert.equal(filtered.rows.length,1);assert.equal(filtered.rows[0].action,'LOGIN_SUCCESS');
 assert.equal(history.page(file,{username:'prashant',day,view:'files'}).rows.length,1);
 assert.equal(history.page(file,{username:'prashant',day,view:'all',search:'prashant synthetic.jpeg'}).rows.length,1);
});
test('missing sign-in evidence is reported as unknown rather than invented old-session use',async t=>{
 const file=fixture(t,[event(),event()]);const s=await history.summary(file,{users:[]},'prashant',day);
 assert.equal(s.signInCount,0);assert.equal(s.conclusion,'sign_in_time_unknown');assert.equal(s.counts.files,2);assert.equal(s.sources.not_recorded,2);
});
test('records actual sign-ins on India-day boundaries without treating file requests as logins',async t=>{
 const rows=[event({at:new Date(start-1).toISOString(),action:'LOGIN_SUCCESS'}),event({at:new Date(start).toISOString(),action:'LOGIN_SUCCESS'}),event(),event({at:new Date(start+86400000).toISOString(),action:'LOGIN_SUCCESS'})];
 const s=await history.summary(fixture(t,rows),{users:[]},'prashant',day);assert.equal(s.signInCount,1);assert.equal(s.conclusion,'new_login_recorded');assert.equal(s.activityCount,1);
});
test('earlier-session conclusion requires captured session evidence; shared login remains distinct',async t=>{
 const rows=[event({auth:{source:'legacy_session',issuedAt:start-3600000}}),event({auth:{source:'shared_basic'}})];
 const s=await history.summary(fixture(t,rows),{users:[]},'prashant',day);assert.equal(s.conclusion,'earlier_session_observed');assert.equal(s.earlierSessionActivity,1);assert.equal(s.sources.shared_basic,1);assert.equal(s.signInCount,0);
});
test('security pagination preserves older events despite hundreds of image requests',t=>{
 const rows=Array.from({length:610},(_,i)=>event({action:'LOGIN_SUCCESS',sequence:i}));rows.push(...Array.from({length:900},()=>event()));const file=fixture(t,rows);
 const p1=history.page(file,{view:'security'});assert.equal(p1.rows.length,500);assert.equal(p1.rows[0].sequence,609);assert.notEqual(p1.nextBefore,null);
 const p2=history.page(file,{view:'security'},p1.nextBefore);assert.equal(p2.rows.length,110);assert.equal(p2.rows[0].sequence,109);assert.equal(p2.rows.at(-1).sequence,0);
});
test('invalid calendar dates are rejected instead of silently selecting another day',()=>{assert.throws(()=>history.dayRange('2026-02-31'));assert.throws(()=>history.dayRange('invalid'));});

test('automatic reminder checks are separate from human data-change requests',t=>{const file=fixture(t,[event({method:'POST',path:'/api/daily-sop/reminders'}),event({method:'PATCH',path:'/api/expenses/EX-test'})]);assert.equal(history.page(file,{view:'background'}).rows.length,1);assert.equal(history.page(file,{view:'changes'}).rows.length,1);});
