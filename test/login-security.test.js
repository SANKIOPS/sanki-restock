'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),os=require('node:os'),path=require('node:path'),crypto=require('node:crypto');
const root=fs.mkdtempSync(path.join(os.tmpdir(),'sanki-security-test-'));
process.env.DATA_PATH=path.join(root,'data.json');process.env.USERS_PATH=path.join(root,'users.json');
process.env.SESSION_SECRET='synthetic-security-test-secret';process.env.SECURITY_TRUST_PROXY='loopback';
process.env.API_KEY='synthetic-service-key';
const password='synthetic-password-for-test',salt='synthetic-salt',pw=salt+':'+crypto.scryptSync(password,salt,64).toString('hex');
fs.writeFileSync(process.env.USERS_PATH,JSON.stringify({users:[
 {username:'gaganlambasanki',roles:['owner','claimant'],password:pw},
 {username:'prashant',roles:['admin','content_team'],permissions:{personalAccounting:true},password:pw},
 {username:'shivam',roles:['samast_accounting','claimant'],password:pw},
 {username:'staff',roles:['claimant'],password:pw},
 {username:'wrong-owner',roles:['owner'],password:pw}
]}));
const express=require('express'),OTPAuth=require('otpauth'),users=require('../modules/auth-users'),{gate}=require('../auth');
const app=express();app.set('trust proxy','loopback');app.use(express.json());app.use(users.security.middleware);app.use(gate);app.use(users.router);
app.get('/api/future-feature',(req,res)=>res.json({success:true}));app.get('/api/pl/report/export',(req,res)=>res.json({success:true}));
app.get('/api/expenses/photo/:file',(req,res)=>res.json({success:true}));
app.get('/security.html',(req,res)=>res.send('Security'));
let clock=Date.now(),realNow=Date.now;Date.now=()=>clock;
const advance=()=>{clock+=31000;};
const saved=()=>JSON.parse(fs.readFileSync(process.env.USERS_PATH));
function code(secret){return new OTPAuth.TOTP({secret:OTPAuth.Secret.fromBase32(secret)}).generate({timestamp:clock});}
test('Owner enrolment, recovery, permissions, trusted-device approval and logging',async t=>{
 const server=app.listen(0,'127.0.0.1');await new Promise(r=>server.once('listening',r));
 t.after(()=>{server.close();Date.now=realNow;fs.rmSync(root,{recursive:true,force:true});});
 const base='http://127.0.0.1:'+server.address().port;
 function client(ip='203.0.113.10'){const jar={};return {jar,ip,async call(url,body,headers={}){const r=await fetch(base+url,{method:body?'POST':'GET',headers:{'Content-Type':'application/json','User-Agent':'Synthetic Desktop Browser','X-Forwarded-For':this.ip,Cookie:Object.entries(jar).map(([k,v])=>k+'='+v).join('; '),...headers},body:body?JSON.stringify(body):undefined,redirect:'manual'});for(const h of r.headers.getSetCookie()){const item=h.split(';')[0],i=item.indexOf('=');jar[item.slice(0,i)]=item.slice(i+1);}const type=r.headers.get('content-type')||'';return {status:r.status,d:type.includes('json')?await r.json():await r.text()};}};}
 const owner=client(),staff=client('203.0.113.20');let setup;
 await t.test('existing Owner can log in and set up MFA without staff restrictions',async()=>{
  assert.equal((await owner.call('/api/auth/login',{username:'gaganlambasanki',password})).d.success,true);
  assert.equal((await owner.call('/api/security/status')).d.enabled,false);
  const rejected=await owner.call('/api/security/enrol/start',{password:'incorrect-test-password'});
  assert.equal(rejected.status,403);assert.match(rejected.d.error,/Owner password was not accepted/);assert.match(rejected.d.error,/No authenticator code is needed/);
  assert.equal(saved().loginSecurity.enrolment,undefined);
  setup=(await owner.call('/api/security/enrol/start',{password})).d;assert.equal(setup.recovery.length,10);assert.match(setup.qr,/^data:image\/png;base64,/);
  assert.equal(saved().loginSecurity.mfa,undefined);
  assert.ok(!fs.readFileSync(process.env.USERS_PATH,'utf8').includes(setup.manualKey));
 });
 await t.test('legacy session activity is distinguishable without claiming a new sign-in',async()=>{
  const legacy=client('203.0.113.22'),payload=Buffer.from(JSON.stringify({u:'prashant',r:'admin',exp:clock+12*3600000})).toString('base64url');
  legacy.jar.sanki_session=payload+'.'+crypto.createHmac('sha256',process.env.SESSION_SECRET).update(payload).digest('base64url');
  assert.equal((await legacy.call('/api/expenses/photo/synthetic-legacy.jpeg')).status,200);
  const rows=(await owner.call('/api/security/history?username=prashant&view=files')).d.rows;
  assert.equal(rows.length,1);assert.equal(rows[0].auth.source,'legacy_session');assert.equal(rows[0].auth.issuedAtEstimated,true);
  const clean=(await owner.call('/api/security/history?username=prashant&view=security')).d.rows;assert.equal(clean.length,0);
  const summary=(await owner.call('/api/security/login-summary?username=prashant&day='+new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Kolkata'}).format(new Date(clock)))).d;
  assert.equal(summary.signInCount,0);assert.equal(summary.conclusion,'sign_in_time_unknown');
 });
 await t.test('cannot activate or enrol without verifying the saved recovery backup',async()=>{
  assert.equal((await owner.call('/api/security/activate',{password})).status,400);
  const wrongOtp=await owner.call('/api/security/enrol/confirm',{code:'not-a-code',recoveryCode:setup.recovery[0]});
  assert.equal(wrongOtp.status,400);assert.equal(wrongOtp.d.field,'authenticator');
  const wrongBackup=await owner.call('/api/security/enrol/confirm',{code:code(setup.manualKey),recoveryCode:'wrong'});
  assert.equal(wrongBackup.status,400);assert.equal(wrongBackup.d.field,'recovery');assert.match(wrongBackup.d.error,/authenticator code is correct/);
  assert.equal(saved().loginSecurity.mfa,undefined);
  // Any saved code proves backup possession; tolerate copying case, spacing and separators.
  const recoveryCopy=setup.recovery[9].replaceAll('-',' ').toUpperCase();
  const copiedOtp=code(setup.manualKey).replace(/(.{3})/g,'$1 ').trim();
  assert.equal((await owner.call('/api/security/enrol/confirm',{code:copiedOtp,recoveryCode:recoveryCopy})).d.success,true);
  assert.ok(!saved().loginSecurity.mfa.recovery.includes(crypto.createHash('sha256').update(setup.recovery[9]).digest('hex')));
  assert.equal(saved().loginSecurity.mfa.recovery.length,9);
  assert.equal((await owner.call('/api/security/status')).status,200);
 });
 await t.test('activation requires proxy configuration and fresh MFA; Owner stays signed in',async()=>{
  delete process.env.SECURITY_TRUST_PROXY;advance();assert.equal((await owner.call('/api/security/activate',{password,code:code(setup.manualKey)})).status,400);process.env.SECURITY_TRUST_PROXY='loopback';
  assert.equal((await owner.call('/api/security/activate',{password,code:'invalid'})).status,403);
  owner.ip='203.0.113.11'; // Ingress correction before activation must not invalidate the retained Owner session.
  advance();assert.equal((await owner.call('/api/security/activate',{password,code:code(setup.manualKey)})).d.success,true);
  const s=saved();assert.equal(s.loginSecurity.enabled,true);assert.deepEqual(s.users.find(u=>u.username==='gaganlambasanki').roles,['owner']);
  assert.ok(!s.users.find(u=>u.username==='prashant').roles.includes('admin'));assert.equal(s.users.find(u=>u.username==='prashant').permissions.personalAccounting,false);
  assert.equal((await owner.call('/api/security/status')).status,200);
 });
 await t.test('staff receive no session until the Owner approves their exact IP and device',async()=>{
  const login=await staff.call('/api/auth/login',{username:'prashant',password});assert.equal(login.status,202);assert.equal(staff.jar.sanki_session,undefined);
  assert.equal((await staff.call('/api/auth/approval-status')).d.approvalPending,true);
  const status=(await owner.call('/api/security/status')).d;assert.equal(status.requests.length,1);
  advance();assert.equal((await owner.call('/api/security/requests/'+status.requests[0].id+'/decision',{password,code:code(setup.manualKey),approve:true})).status,200);
  assert.equal((await staff.call('/api/auth/approval-status')).d.success,true);assert.ok(staff.jar.sanki_session);
  assert.equal((await staff.call('/api/security/login-summary?username=prashant&day=2026-12-23')).status,403);
  assert.equal((await staff.call('/api/admin/users')).status,403);
  assert.equal((await staff.call('/api/security/history')).status,403);
  assert.equal((await staff.call('/api/pl/report/export')).status,403);
 });
 await t.test('IP changes during a session require a new approval and legacy shared API keys cannot bypass it',async()=>{
  staff.ip='203.0.113.21';assert.equal((await staff.call('/api/auth/me')).status,401);
  assert.equal((await staff.call('/api/auth/login',{username:'prashant',password})).status,202);
  const untrusted=client();assert.equal((await untrusted.call('/api/future-feature',undefined,{'x-api-key':'synthetic-service-key'})).status,401);
 });
 await t.test('a new browser at the same IP also needs approval; cross-site security changes are rejected',async()=>{
  const browser=client('203.0.113.20');assert.equal((await browser.call('/api/auth/login',{username:'prashant',password})).status,202);
  assert.equal((await owner.call('/api/security/enrol/start',{password},{Origin:'https://untrusted.example'})).status,403);
  // The real public HTTPS origin must work even before Express trusts the hosting proxy.
  assert.equal((await owner.call('/api/security/status',undefined,{Origin:'https://sanki-ops.up.railway.app'})).status,200);
 });
 await t.test('Owner management cannot create another Owner or Admin',async()=>{
  assert.equal((await owner.call('/api/admin/users',{username:'new-owner',password,roles:['owner']})).status,400);
  assert.equal((await owner.call('/api/admin/users/roles',{username:'staff',roles:['admin']})).status,400);
  assert.equal((await owner.call('/api/admin/users/role',{username:'gaganlambasanki',role:'claimant'})).status,400);
  assert.equal((await owner.call('/api/admin/users/delete',{username:'gaganlambasanki'})).d.success,false);
 });
 await t.test('resetting a staff password invalidates existing sessions and pending approvals',async()=>{
  const before=saved().users.find(u=>u.username==='prashant').sessionVersion;
  assert.equal((await owner.call('/api/admin/reset-password',{username:'prashant',password:password+'-changed'})).d.success,true);
  assert.equal(saved().users.find(u=>u.username==='prashant').sessionVersion,before+1);
  const status=(await owner.call('/api/security/status')).d;
  const request=status.requests.find(r=>r.username==='prashant');advance();
  assert.equal((await owner.call('/api/security/requests/'+request.id+'/decision',{password,code:code(setup.manualKey),approve:true})).status,409);
  assert.equal((await staff.call('/api/auth/approval-status')).status,401);
 });
 await t.test('lost authenticator recovery is one-use and grants only replacement access',async()=>{
  const recovered=client('203.0.113.30');const result=await recovered.call('/api/auth/login',{username:'gaganlambasanki',password,code:setup.recovery[1]});
  assert.equal(result.d.success,true);assert.equal(result.d.home,'/security.html');
  assert.equal((await recovered.call('/api/future-feature')).status,403);
  assert.equal((await recovered.call('/api/admin/users')).status,403);
  assert.equal((await recovered.call('/api/security/activate',{password,code:setup.recovery[2]})).status,403);
  const duplicate=client();assert.equal((await duplicate.call('/api/auth/login',{username:'gaganlambasanki',password,code:setup.recovery[1]})).d.success,false);
  const replacement=(await recovered.call('/api/security/enrol/start',{password})).d;assert.equal(replacement.success,true);
  advance();assert.equal((await recovered.call('/api/security/enrol/confirm',{code:code(replacement.manualKey),recoveryCode:replacement.recovery[0]})).d.success,true);
  assert.equal((await recovered.call('/api/future-feature')).status,200);
  assert.equal((await owner.call('/api/security/status')).status,401);
  Object.assign(owner.jar,recovered.jar);owner.ip=recovered.ip;setup=replacement;
 });
 await t.test('Owner password change requires MFA, retains this session and invalidates the old password',async()=>{
  const changed=password+'-owner-new';advance();
  assert.equal((await owner.call('/api/security/password',{password,newPassword:changed,code:'invalid'})).status,403);
  assert.equal((await owner.call('/api/security/password',{password,newPassword:changed,code:code(setup.manualKey)})).d.success,true);
  assert.equal((await owner.call('/api/security/status')).status,200);
  const other=client('203.0.113.40');advance();
  assert.equal((await other.call('/api/auth/login',{username:'gaganlambasanki',password,code:code(setup.manualKey)})).status,401);
  assert.equal((await other.call('/api/auth/login',{username:'gaganlambasanki',password:changed,code:code(setup.manualKey)})).d.success,true);
 });
 await t.test('history records login/activity context without passwords, OTP seeds or recovery codes',async()=>{
  const d=(await owner.call('/api/security/history')).d;assert.ok(d.rows.some(r=>r.action==='OWNER_RECOVERY_LOGIN'));assert.ok(d.rows.some(r=>r.action==='LOGIN_APPROVED'));
  const log=fs.readFileSync(path.join(root,'security-activity.jsonl'),'utf8');assert.ok(!log.includes(password));assert.ok(!log.includes(setup.manualKey));assert.ok(!log.includes(setup.recovery[1]));assert.ok(!log.includes(owner.jar.sanki_session));assert.ok(d.rows.every(r=>r.at&&r.ip&&r.userAgent));
 });
});
