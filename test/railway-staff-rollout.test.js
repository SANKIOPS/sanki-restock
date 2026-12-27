'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('fs'),os=require('os'),path=require('path'),crypto=require('crypto');
const root=fs.mkdtempSync(path.join(os.tmpdir(),'railway-staff-rollout-'));
process.env.DATA_PATH=path.join(root,'data.json');process.env.USERS_PATH=path.join(root,'users.json');process.env.SESSION_SECRET='synthetic-railway-rollout';
process.env.SECURITY_CLIENT_IP_SOURCE='railway-http-edge';process.env.SECURITY_RAILWAY_EDGE_CONFIRMED='false';
for(const k of ['PROJECT','SERVICE','ENVIRONMENT'])process.env['SECURITY_RAILWAY_'+k+'_ID']=process.env['RAILWAY_'+k+'_ID']='synthetic-'+k;
const password='synthetic-owner-and-staff-password',salt='synthetic-salt',hash=salt+':'+crypto.scryptSync(password,salt,64).toString('hex');
fs.writeFileSync(process.env.USERS_PATH,JSON.stringify({users:[{username:'gaganlambasanki',roles:['owner'],password:hash},{username:'prashant',roles:['admin','accounting'],password:hash}]}));
fs.writeFileSync(path.join(root,'expenses.json'),JSON.stringify({expenses:{
 'EX-02104':{id:'EX-02104',status:'pending',nature:'SANKI',particulars:'Synthetic expense review',payments:[]},
 'EX-02105':{id:'EX-02105',status:'pending',nature:'PERSONAL',particulars:'Synthetic private expense',payments:[]}
}}));
const express=require('express'),OTPAuth=require('otpauth'),authUsers=require('../modules/auth-users'),{gate}=require('../auth');
const app=express();app.use(express.json());app.use(authUsers.security.middleware);app.use(gate);app.use(authUsers.router);
app.post('/api/expenses/:id/approve',(req,res)=>res.json({success:true,delegatedTo:req.user.username}));
app.post('/api/expenses/bank-statements/test/finalize',(req,res)=>res.json({success:true}));
app.post('/api/expenses/bank-statements/finalize',(req,res)=>res.status(202).json({success:true,approvalPending:true}));
app.post('/api/salary/test/approve',(req,res)=>res.json({success:true}));
app.use(require('../modules/expenses').router);
let clock=Date.now(),realNow=Date.now;Date.now=()=>clock;
const tick=()=>{clock+=31000;};
const otp=key=>new OTPAuth.TOTP({secret:OTPAuth.Secret.fromBase32(key)}).generate({timestamp:clock});
test('Railway ingress cutover preserves Owner and enforces staff approval',async t=>{
 const server=app.listen(0,'127.0.0.1');await new Promise(r=>server.once('listening',r));t.after(()=>{server.close();Date.now=realNow;fs.rmSync(root,{recursive:true,force:true});});
 const base='http://127.0.0.1:'+server.address().port;
 function client(ip){const jar={};return {ip,jar,async call(url,body,override={}){const r=await fetch(base+url,{method:body?'POST':'GET',headers:{'Content-Type':'application/json','User-Agent':'Synthetic Railway Browser','x-real-ip':this.ip,'x-forwarded-for':'203.0.113.9','x-forwarded-proto':'https','x-forwarded-host':'sanki-ops.up.railway.app','x-railway-edge':'test-pop','x-railway-request-id':'synthetic-id',Cookie:Object.entries(jar).map(([k,v])=>k+'='+v).join('; '),...override},body:body?JSON.stringify(body):undefined,redirect:'manual'});for(const h of r.headers.getSetCookie()){const item=h.split(';')[0],i=item.indexOf('=');jar[item.slice(0,i)]=item.slice(i+1);}return {status:r.status,d:await r.json()};}};}
 const owner=client('8.8.8.8'),staff=client('1.1.1.2');let key;
 await t.test('Owner enrolment remains possible before network confirmation',async()=>{
  assert.equal((await owner.call('/api/auth/login',{username:'gaganlambasanki',password})).status,200);
  assert.equal((await staff.call('/api/auth/login',{username:'prashant',password})).status,200);
  const setup=(await owner.call('/api/security/enrol/start',{password})).d;key=setup.manualKey;
  assert.equal((await owner.call('/api/security/enrol/confirm',{code:otp(key),recoveryCode:setup.recovery[0]})).status,200);
  assert.equal((await owner.call('/api/security/status')).d.proxyConfigured,false);
  assert.equal((await owner.call('/api/security/activate',{password,code:otp(key)})).status,400);
 });
 await t.test('confirmed real-IP source rebinds Owner on activation and invalidates old staff cookies',async()=>{
  process.env.SECURITY_RAILWAY_EDGE_CONFIRMED='true';
  assert.equal((await owner.call('/api/security/status')).d.clientIp,'8.8.8.8');
  tick();assert.equal((await owner.call('/api/security/activate',{password,code:otp(key)})).status,200);
  const status=(await owner.call('/api/security/status')).d;assert.equal(status.enabled,true);assert.equal(status.ipSource,'railway-http-edge');
  assert.equal((await staff.call('/api/auth/me')).status,401);
 });
 await t.test('employee cannot complete a new login until the Owner approves that actual IP and device',async()=>{
  assert.equal((await staff.call('/api/auth/login',{username:'prashant',password})).status,202);
  assert.equal((await staff.call('/api/auth/approval-status')).d.approvalPending,true);
  const pending=(await owner.call('/api/security/status')).d.requests[0];assert.equal(pending.ip,'1.1.1.2');assert.equal(pending.ipVerified,true);
  tick();assert.equal((await owner.call('/api/security/requests/'+pending.id+'/decision',{password,code:otp(key),approve:true})).status,200);
  assert.equal((await staff.call('/api/auth/approval-status')).d.success,true);
  assert.equal((await staff.call('/api/auth/me')).status,200);
 });
 await t.test('Prashant may approve and reject individual expenses without receiving other final approvals',async()=>{
  const approval=await staff.call('/api/expenses/EX-02104/approve',{expectedStatus:'pending'});
  assert.equal(approval.status,200);assert.equal(approval.d.delegatedTo,'prashant');
  const rejection=await staff.call('/api/expenses/EX-02104/reject',{reason:'Use the employee advance workflow'});
  assert.equal(rejection.status,200);assert.equal(rejection.d.expense.rejectedBy,'prashant');
  assert.equal(rejection.d.expense.status,'rejected');
  assert.equal((await staff.call('/api/expenses/EX-02104/reject',{reason:'Already rejected'})).status,400);
  assert.equal((await staff.call('/api/expenses/EX-02105/reject',{reason:'Private expense'})).status,403);
  const submission=await staff.call('/api/expenses/bank-statements/finalize',{draftId:'synthetic'});
  assert.equal(submission.status,202);assert.equal(submission.d.approvalPending,true);
  for(const url of ['/api/expenses/bank-statements/test/finalize','/api/salary/test/approve','/api/expenses/gokwik-reports/approve','/api/expenses/gokwik-reports/reject'])assert.equal((await staff.call(url,{})).status,403,url);
  const store=JSON.parse(fs.readFileSync(process.env.USERS_PATH,'utf8'));
  store.users.find(u=>u.username==='prashant').permissions.businessAccounting=false;
  fs.writeFileSync(process.env.USERS_PATH,JSON.stringify(store));
  assert.equal((await staff.call('/api/expenses/EX-02104/approve',{})).status,403);
  assert.equal((await staff.call('/api/expenses/EX-02104/reject',{})).status,403);
  assert.equal((await staff.call('/api/expenses/bank-statements/finalize',{})).status,403);
  store.users.find(u=>u.username==='prashant').permissions.businessAccounting=true;
  fs.writeFileSync(process.env.USERS_PATH,JSON.stringify(store));
 });
 await t.test('a visitor forwarding chain cannot change the chosen address; an actual new IP needs approval',async()=>{
  assert.equal((await staff.call('/api/auth/me',undefined,{'x-forwarded-for':'8.8.8.8, 127.0.0.1'})).status,200);
  staff.ip='1.1.1.3';assert.equal((await staff.call('/api/auth/me')).status,401);
  assert.equal((await staff.call('/api/auth/login',{username:'prashant',password})).status,202);
 });
 await t.test('missing ingress evidence cannot issue a staff or Owner session; restoring it retains the Owner cookie',async()=>{
  assert.equal((await owner.call('/api/auth/me',undefined,{'x-railway-edge':''})).status,401);
  tick();assert.equal((await owner.call('/api/auth/login',{username:'gaganlambasanki',password,code:otp(key)},{'x-railway-edge':''})).status,503);
  assert.equal((await owner.call('/api/security/status')).status,200);
 });
 await t.test('employee password-login policy removes IP/device approval without disabling Owner MFA or roles',async()=>{
  process.env.SECURITY_STAFF_LOGIN_APPROVAL_REQUIRED='false';
  t.after(()=>{delete process.env.SECURITY_STAFF_LOGIN_APPROVAL_REQUIRED;});
  const fresh=client('9.9.9.9');
  assert.equal((await fresh.call('/api/auth/login',{username:'prashant',password:'incorrect-password'})).status,401);
  assert.equal((await fresh.call('/api/auth/login',{username:'prashant',password})).status,200);
  fresh.ip='1.0.0.1';assert.equal((await fresh.call('/api/auth/me')).status,200,'changing employee IP must not require approval');
  assert.equal((await fresh.call('/api/security/status')).status,403);
  assert.equal((await fresh.call('/api/salary/test/approve',{})).status,403);
  assert.equal((await staff.call('/api/auth/approval-status')).status,401,'old pending login must restart with password, not become approved automatically');
  const status=(await owner.call('/api/security/status')).d;
  assert.equal(status.enabled,true);assert.equal(status.staffLoginApprovalRequired,false);assert.equal(status.mfaEnrolled,true);assert.equal(status.recoveryCodesRemaining,9);
  const ownerNew=client('4.2.2.2');
  assert.equal((await ownerNew.call('/api/auth/login',{username:'gaganlambasanki',password})).d.mfaRequired,true);
  tick();assert.equal((await ownerNew.call('/api/auth/login',{username:'gaganlambasanki',password,code:otp(key)})).status,200);
  ownerNew.ip='4.2.2.3';assert.equal((await ownerNew.call('/api/auth/me')).status,401,'Owner session protection remains enabled');
 });
 await t.test('Owner password-login setting removes only sign-in MFA and keeps security changes protected',async()=>{
  process.env.SECURITY_OWNER_LOGIN_MFA_REQUIRED='false';
  t.after(()=>{delete process.env.SECURITY_OWNER_LOGIN_MFA_REQUIRED;});
  const ownerPassword=client('4.2.2.4');
  assert.equal((await ownerPassword.call('/api/auth/login',{username:'gaganlambasanki',password:'incorrect-password'})).status,401);
  assert.equal((await ownerPassword.call('/api/auth/login',{username:'gaganlambasanki',password})).status,200);
  const status=(await ownerPassword.call('/api/security/status')).d;
  assert.equal(status.ownerLoginMfaRequired,false);assert.equal(status.enabled,true);assert.equal(status.mfaEnrolled,true);assert.equal(status.recoveryCodesRemaining,9);
  assert.equal((await ownerPassword.call('/api/security/revoke',{username:'prashant',password})).status,403,'sensitive changes still require a fresh authenticator code');
  const history=fs.readFileSync(path.join(root,'security-activity.jsonl'),'utf8');
  assert.match(history,/LOGIN_SUCCESS/);assert.match(history,/gaganlambasanki/);
 });
});
