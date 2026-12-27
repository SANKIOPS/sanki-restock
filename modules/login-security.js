'use strict';
// Stateful session/device approval layered onto the existing user store.
// All state transitions below are synchronous: do not add await between read/write.
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const clientIp = require('./client-ip');
const OTPAuth = require('otpauth');
const QRCode = require('qrcode');
const geoip = require('geoip-country');
const history = require('./security-history');
const DEVICE = 'sanki_device', PENDING = 'sanki_login_request';
const TTL = 12 * 3600000, REQUEST_TTL = 15 * 60000;
const random = () => crypto.randomBytes(32).toString('base64url');
const normalizeRecovery = value => {
  const raw=String(value||'').replace(/[\s\-\u2010-\u2015\u2212]/g,'').toLowerCase();
  return /^[a-f0-9]{32}$/.test(raw)?raw.match(/.{8}/g).join('-'):null;
};
const hash = value => crypto.createHash('sha256').update(String(value)).digest('hex');
const options = maxAge => ({httpOnly:true, secure:true, sameSite:'strict', path:'/', maxAge});
const APPROVED_ROLES = {
  prashant:['accounting','samast_accounting','procurement','inventory','content_team','model_calendar'],
  shivam:['samast_accounting','personal_claimant','claimant'],
  tushar:['inventory','procurement','warehouse','stocksearch'],
  arshpreet:['claimant'], pradeep:['claimant'],
  krishankant:['image_reviewer','content_team','stocksearch'],
  divya:['content_team'], himanshu:['content_team'], shubham:['content_team'], ayush:['content_team'], mili:['content_team']
};
module.exports = function createSecurity({router, loadUsers, saveUsers, verifyPassword, hashPassword, signSession, parseCookies, owner, secret, usersPath, userView, sessionUser}) {
  const key = crypto.createHash('sha256').update('sanki-mfa-storage-v1\0' + secret).digest();
  const logPath = path.join(path.dirname(usersPath), 'security-activity.jsonl');
  function state(s) { return s.loginSecurity ||= {enabled:false, sessions:{}, requests:{}, devices:{}, limits:{}}; }
  function enabled() { return state(loadUsers()).enabled === true; }
  // Deployment policy changes only employee IP/device approval. Keep the
  // security gate enabled so Owner MFA, roles and legacy-auth protections stay on.
  function staffApprovalRequired(s) { return state(s).enabled === true && process.env.SECURITY_STAFF_LOGIN_APPROVAL_REQUIRED !== 'false'; }
  function ownerLoginMfaRequired() { return process.env.SECURITY_OWNER_LOGIN_MFA_REQUIRED !== 'false'; }
  function seal(value) {
    const iv = crypto.randomBytes(12), cipher = crypto.createCipheriv('aes-256-gcm', key, iv);
    const encrypted = Buffer.concat([cipher.update(value, 'utf8'), cipher.final()]);
    return [iv, cipher.getAuthTag(), encrypted].map(x=>x.toString('base64url')).join('.');
  }
  function unseal(value) {
    const [iv, tag, body] = value.split('.').map(x=>Buffer.from(x,'base64url'));
    const cipher = crypto.createDecipheriv('aes-256-gcm', key, iv); cipher.setAuthTag(tag);
    return Buffer.concat([cipher.update(body), cipher.final()]).toString('utf8');
  }
  function context(req, res, create=false) {
    let device = req.securityDeviceRaw || parseCookies(req)[DEVICE];
    if (!/^[A-Za-z0-9_-]{43}$/.test(device || '')) {
      device = create ? random() : '';
      if (device && res) {req.securityDeviceRaw=device;res.cookie(DEVICE, device, options(365*86400000));}
    }
    const network=clientIp.resolve(req),ip=network.ip;
    const ua = String(req.headers['user-agent'] || '').slice(0,500);
    const location = geoip.lookup(ip);
    return {ip, ipVerified:network.verified,ipSource:network.source,networkCheck:network, device:device ? hash(device) : '', agent:hash(ua), userAgent:ua,
      location:location ? new Intl.DisplayNames(['en'],{type:'region'}).of(location.country) : 'Unavailable'};
  }
  function event(req, action, username, detail={}) {
    const c = context(req);
    const row = {at:new Date().toISOString(), action, actor:req.user?.username||(['LOGIN_SUCCESS','OWNER_RECOVERY_LOGIN'].includes(action)?username:null), username:String(username || '').slice(0,80), ip:c.ip,
      location:c.location, ipVerified:c.ipVerified, userAgent:c.userAgent, device:c.device.slice(0,12), auth:req.authTrace||req.user?.authTrace||null, network:c.networkCheck, ...detail};
    // No credentials, OTPs, QR seeds, cookies or request bodies are logged.
    fs.appendFileSync(logPath, JSON.stringify(row)+'\n', {mode:0o600});
  }
  function limited(s, req, username, action='login') {
    const st=state(s), now=Date.now();
    const keys=[action+':ip:'+hash(context(req).ip), action+':user:'+hash(username+'\0'+context(req).ip)];
    let denied=false;
    for(const k of keys) {
      const row=st.limits[k];
      const r=(!row || now-row.start>15*60000) ? {start:now,count:0} : row;
      r.count++; st.limits[k]=r;
      if(r.count>(k.includes(':ip:')?50:10)) denied=true;
    }
    for(const [k,v] of Object.entries(st.limits)) if(now-v.start>15*60000) delete st.limits[k];
    saveUsers(s); return denied;
  }
  function otp(mfa, token) {
    token=String(token||'').replace(/\s/g,'');
    if(!mfa || !/^\d{6}$/.test(token)) return false;
    let totp;try{totp=new OTPAuth.TOTP({issuer:'SANKI',label:owner,algorithm:'SHA1',digits:6,period:30,secret:OTPAuth.Secret.fromBase32(unseal(mfa.secret))});}catch{return false;}
    const delta=totp.validate({token:String(token),window:1});
    if(delta===null) return false;
    const counter=Math.floor(Date.now()/30000)+delta;
    if(counter<=(mfa.lastCounter ?? -1)) return false;
    mfa.lastCounter=counter; return true;
  }
  function factor(st, code, allowRecovery=false) {
    if(otp(st.mfa,code)) return 'authenticator';
    if(allowRecovery && typeof code==='string' && code.length>=20) {
      const normalized=normalizeRecovery(code);
      const i=normalized?(st.mfa?.recovery||[]).indexOf(hash(normalized)):-1;
      if(i>=0) {st.mfa.recovery.splice(i,1);return 'recovery';}
    }
    return null;
  }
  function issue(s,u,req,res,{recoveryOnly=false}={}) {
    const st=state(s), c=context(req,res,true), sid=random(), now=Date.now();
    for(const [k,v] of Object.entries(st.sessions)) if(v.expires<=now) delete st.sessions[k];
    st.sessions[hash(sid)]={username:u.username,...c,createdAt:now,expires:now+TTL,recoveryOnly,version:u.sessionVersion||0};
    saveUsers(s);
    req.authTrace={source:'recorded_session',reference:hash(sid).slice(0,16),issuedAt:now,issuedAtEstimated:false,expiresAt:now+TTL};
    res.cookie('sanki_session',signSession({u:u.username,sid,version:u.sessionVersion||0,exp:now+TTL}),options(TTL));
    return {...userView(u),home:recoveryOnly?'/security.html':userView(u).home};
  }
  function validSession(s,p,req) {
    const st=state(s), u=s.users.find(x=>x.username===p.u);
    if(!u || u.disabled || (p.version||0)!==(u.sessionVersion||0)) return false;
    const required=st.enabled || (u.username===owner && !!st.mfa);
    if(st.enabled&&!clientIp.resolve(req).verified)return false;
    if(!required && !p.sid) return true; // Owner migration session survives until enrolment succeeds.
    const row=st.sessions[hash(p.sid||'')],c=context(req);
    return !!row && row.username===u.username && row.expires>Date.now() && row.version===(u.sessionVersion||0) &&
      (!st.enabled || u.username!==owner && !staffApprovalRequired(s) || row.ip===c.ip) && row.device===c.device && row.agent===c.agent;
  }
  function recoveryOnly(req) {
    const token=parseCookies(req).sanki_session;
    // Read only a session already authenticated by the outer gate.
    if(!token || !req.user) return false;
    const row=Object.values(state(loadUsers()).sessions).find(x=>x.username===req.user.username && x.device===context(req).device && x.recoveryOnly && x.expires>Date.now());
    return !!row;
  }
  function login(req,res,u,s) {
    const st=state(s);
    if(st.enabled&&!clientIp.resolve(req).verified)return res.status(503).json({success:false,error:'Secure network verification is unavailable. Contact the Owner; access has not been granted.'});
    if(u.disabled) return res.status(403).json({success:false,error:'This account is disabled.'});
    if(u.username===owner && st.mfa && ownerLoginMfaRequired()) {
      const method=factor(st,req.body.code,true);
      if(!method) {saveUsers(s);event(req,'LOGIN_MFA_REQUIRED',u.username);return res.status(401).json({success:false,mfaRequired:true,error:'Enter a fresh authenticator code or an unused recovery code.'});}
      const view=issue(s,u,req,res,{recoveryOnly:method==='recovery'});
      event(req,method==='recovery'?'OWNER_RECOVERY_LOGIN':'LOGIN_SUCCESS',u.username);
      return res.json({success:true,...view});
    }
    const c=context(req,res,true);
    if(staffApprovalRequired(s) && u.username!==owner) {
      const known=Object.values(st.devices).some(d=>d.username===u.username && d.device===c.device && d.agent===c.agent && d.ip===c.ip && !d.revoked);
      if(!known) {
        const token=random(),id=crypto.randomUUID();
        for(const [k,v] of Object.entries(st.requests)) if(v.expires<Date.now()) delete st.requests[k];
        if(Object.values(st.requests).filter(v=>v.username===u.username && v.status==='pending').length>=5) return res.status(429).json({success:false,error:'An approval is already pending. Wait for the Owner.'});
        st.requests[id]={id,token:hash(token),username:u.username,...c,status:'pending',expires:Date.now()+REQUEST_TTL,version:u.sessionVersion||0};
        saveUsers(s);res.cookie(PENDING,token,options(REQUEST_TTL));event(req,'LOGIN_APPROVAL_REQUESTED',u.username,{requestId:id});
        return res.status(202).json({success:false,approvalPending:true,error:'Waiting for Owner approval. Keep this page open.'});
      }
    }
    const view=issue(s,u,req,res);event(req,'LOGIN_SUCCESS',u.username);res.json({success:true,...view});
  }
  function ownerSession(req,res,next) {
    const u=req.user || sessionUser(req);
    if(!u || u.username!==owner || !u.roles.includes('owner')) return res.status(403).json({success:false,error:'Owner only.'});
    req.user=u;res.setHeader('Cache-Control','no-store');next();
  }
  function credentials(req,res,s,{mfa=true,recoverySession=false}={}) {
    const u=s.users.find(x=>x.username===owner),st=state(s);
    if(limited(s,req,owner,'security')) {res.status(429).json({success:false,error:'Too many attempts. Wait 15 minutes.'});return false;}
    let error='';
    if(recoveryOnly(req) && !recoverySession) error='Finish replacing your authenticator before changing other security settings.';
    else if(!u || !verifyPassword(req.body.password,u.password)) error=st.mfa
      ? 'Your Owner password was not accepted. Use your SANKI sign-in password.'
      : 'Your Owner password was not accepted. Use your SANKI sign-in password. No authenticator code is needed for first-time setup.';
    else if(mfa && st.mfa && !(recoverySession&&recoveryOnly(req)) && !factor(st,req.body.code)) error='Enter a fresh authenticator code. If you already used a code, wait for the next one.';
    if(error) {
      saveUsers(s);event(req,'SECURITY_VERIFICATION_FAILED',owner);res.status(403).json({success:false,error});return false;
    }
    return true;
  }
  router.get('/api/auth/approval-status',(req,res)=>{
    res.setHeader('Cache-Control','no-store');const s=loadUsers(),st=state(s), token=parseCookies(req)[PENDING],c=context(req);
    if(!staffApprovalRequired(s)) {res.clearCookie(PENDING,options(0));return res.status(401).json({success:false,error:'Employee login approval is no longer required. Sign in again with your username and password.'});}
    const r=token && Object.values(st.requests).find(r=>r.token===hash(token));
    if(!r || r.expires<Date.now() || r.device!==c.device || r.agent!==c.agent || r.ip!==c.ip) return res.status(401).json({success:false,error:'Approval expired. Sign in again.'});
    const u=s.users.find(x=>x.username===r.username);
    if(!u || u.disabled || (u.sessionVersion||0)!==r.version) return res.status(401).json({success:false,error:'Sign in again.'});
    if(r.status!=='approved') return res.json({success:false,approvalPending:r.status==='pending',error:r.status==='pending'?'Waiting for Owner approval.':'Request denied. Contact the Owner.'});
    delete st.requests[r.id];res.clearCookie(PENDING,options(0));const view=issue(s,u,req,res);event(req,'LOGIN_SUCCESS',u.username);res.json({success:true,...view});
  });
  router.get('/api/security/status',ownerSession,(req,res)=>{
    const store=loadUsers(),st=state(store);res.json({success:true,people:store.users.map(u=>u.username).sort(),today:new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Kolkata'}).format(new Date()),enabled:st.enabled,staffLoginApprovalRequired:staffApprovalRequired(store),ownerLoginMfaRequired:!!st.mfa&&ownerLoginMfaRequired(),mfaEnrolled:!!st.mfa,recoveryCodesRemaining:st.mfa?.recovery?.length||0,
      recoveryOnly:recoveryOnly(req),smsAvailable:false,proxyConfigured:clientIp.resolve(req).verified,clientIp:context(req).ip,ipSource:clientIp.resolve(req).source,networkCheck:clientIp.resolve(req),
      requests:Object.values(st.requests).filter(x=>x.status==='pending'&&x.expires>Date.now()).map(({token,...r})=>r),
      sessions:Object.entries(st.sessions).filter(([,s])=>s.expires>Date.now()).map(([id,s])=>({id,...s})),
      devices:Object.entries(st.devices).map(([id,d])=>({id,...d})),roles:APPROVED_ROLES});
  });
  router.post('/api/security/enrol/start',ownerSession,(req,res,next)=>{
    const s=loadUsers(),st=state(s);
    if(!credentials(req,res,s,{recoverySession:true})) return;
    const totp=new OTPAuth.TOTP({issuer:'SANKI',label:owner,algorithm:'SHA1',digits:6,period:30,secret:new OTPAuth.Secret({size:20})});
    const recovery=Array.from({length:10},()=>crypto.randomBytes(16).toString('hex').match(/.{1,8}/g).join('-'));
    const uri=totp.toString();
    st.enrolment={secret:seal(totp.secret.base32),recovery:recovery.map(hash),expires:Date.now()+10*60000,binding:hash(parseCookies(req).sanki_session||'' )};
    saveUsers(s);event(req,'OWNER_ENROLMENT_STARTED',owner);
    // Generate QR locally: never send the secret to an external QR service.
    QRCode.toDataURL(uri,{errorCorrectionLevel:'M',width:240}).then(qr=>res.json({success:true,qr,recovery,manualKey:totp.secret.base32,expiresAt:st.enrolment.expires})).catch(next);
  });
  router.post('/api/security/enrol/confirm',ownerSession,(req,res)=>{
    const s=loadUsers(),st=state(s),e=st.enrolment;
    if(limited(s,req,owner,'enrol')) return res.status(429).json({success:false,error:'Wait 15 minutes.'});
    if(!e || e.expires<Date.now()) return res.status(400).json({success:false,field:'setup',error:'This setup has expired. Start a new setup and add its new key to Google Authenticator.'});
    if(e.binding!==hash(parseCookies(req).sanki_session||'')) return res.status(400).json({success:false,field:'setup',error:'Your sign-in session changed. Start setup again in this tab.'});
    // Validate both factors without consuming the TOTP if backup verification fails.
    const trial={...e};
    if(!otp(trial,req.body.code)) return res.status(400).json({success:false,field:'authenticator',error:'The six-digit authenticator code does not match this setup. Use the SANKI entry from the latest QR/setup key, choose Time-based, and check that your phone sets its time automatically.'});
    const recoveryCode=normalizeRecovery(req.body.recoveryCode),index=recoveryCode?e.recovery.indexOf(hash(recoveryCode)):-1;
    if(index<0) return res.status(400).json({success:false,field:'recovery',error:'The authenticator code is correct, but the recovery code does not match this setup. Copy any one complete code from the recovery list shown below this QR.'});
    st.mfa={secret:e.secret,lastCounter:trial.lastCounter,recovery:e.recovery.filter((_,i)=>i!==index),enrolledAt:Date.now()};delete st.enrolment;
    // A recovered Owner must replace the lost factor; end every previous Owner session.
    for(const [id,row] of Object.entries(st.sessions)) if(row.username===owner) delete st.sessions[id];
    const u=s.users.find(x=>x.username===owner);issue(s,u,req,res);event(req,'OWNER_MFA_ENROLLED',owner);
    res.json({success:true,message:'Authenticator and recovery verified. Nine unused recovery codes remain.'});
  });
  router.post('/api/security/activate',ownerSession,(req,res)=>{
    const s=loadUsers(),st=state(s);
    if(!st.mfa || st.mfa.recovery.length<2) return res.status(400).json({success:false,error:'Verify your authenticator and recovery codes first.'});
    if(!clientIp.resolve(req).verified) return res.status(400).json({success:false,error:'The deployment must verify its trusted proxy configuration before IP restrictions can be activated.'});
    if(!credentials(req,res,s)) return;
    if(st.enabled) return res.status(409).json({success:false,error:'Security is already active.'});
    st.permissionSnapshot=s.users.map(u=>({username:u.username,roles:u.roles,role:u.role,permissions:u.permissions}));
    for(const u of s.users) {
      if(u.username===owner) {u.roles=['owner'];delete u.role;continue;}
      u.roles=APPROVED_ROLES[u.username] || (u.roles||[u.role]).filter(r=>r&&r!=='owner'&&r!=='admin');
      if(!u.roles.length) u.roles=['claimant'];delete u.role;
      u.permissions={...u.permissions,businessAccounting:u.username==='prashant',personalAccounting:false,metaAds:false,contentPOA:false};
      u.sessionVersion=(u.sessionVersion||0)+1;
    }
    for(const [id,row] of Object.entries(st.sessions)) if(row.username!==owner) delete st.sessions[id];
    for(const d of Object.values(st.devices))if(d.username!==owner)d.revoked=true;
    for(const r of Object.values(st.requests))if(r.username!==owner)r.status='denied';
    st.enabled=true;st.activatedAt=Date.now();st.ipSourceAtActivation=clientIp.resolve(req).source;issue(s,s.users.find(u=>u.username===owner),req,res);event(req,'SECURITY_ACTIVATED',owner);res.json({success:true});
  });
  router.post('/api/security/requests/:id/decision',ownerSession,(req,res)=>{
    const s=loadUsers(),st=state(s),r=st.requests[req.params.id];
    if(!staffApprovalRequired(s))return res.status(409).json({success:false,error:'Employee login approval is disabled. The employee can sign in with their own password.'});
    if(!r || r.status!=='pending' || r.expires<Date.now()) return res.status(404).json({success:false,error:'Request expired.'});
    const employee=s.users.find(u=>u.username===r.username);
    if(!employee || employee.disabled || (employee.sessionVersion||0)!==r.version) {r.status='denied';saveUsers(s);return res.status(409).json({success:false,error:'The account changed. The employee must sign in again.'});}
    if(!credentials(req,res,s)) return;
    const approved=req.body.approve===true;r.status=approved?'approved':'denied';
    if(approved) st.devices[crypto.randomUUID()]={username:r.username,device:r.device,agent:r.agent,ip:r.ip,userAgent:r.userAgent,location:r.location,approvedAt:Date.now()};
    saveUsers(s);event(req,approved?'LOGIN_APPROVED':'LOGIN_DENIED',r.username,{requestId:r.id,approvedBy:owner});res.json({success:true});
  });
  router.post('/api/security/password',ownerSession,(req,res)=>{
    const s=loadUsers(),st=state(s),next=String(req.body.newPassword||'');
    if(next.length<12 || next.length>256) return res.status(400).json({success:false,error:'Use a new password between 12 and 256 characters.'});
    if(!credentials(req,res,s))return;
    const u=s.users.find(x=>x.username===owner);u.password=hashPassword(next);u.sessionVersion=(u.sessionVersion||0)+1;
    for(const [id,row] of Object.entries(st.sessions))if(row.username===owner)delete st.sessions[id];
    issue(s,u,req,res);event(req,'OWNER_PASSWORD_CHANGED',owner);res.json({success:true});
  });
  router.post('/api/security/revoke',ownerSession,(req,res)=>{
    const s=loadUsers(),st=state(s);
    if(!credentials(req,res,s)) return;
    const username=String(req.body.username||'');
    if(username===owner) return res.status(400).json({success:false,error:'Owner recovery and current access must be retained. Replace your authenticator to revoke prior Owner sessions.'});
    const u=s.users.find(x=>x.username===username);if(!u) return res.status(404).json({success:false,error:'User not found.'});
    u.sessionVersion=(u.sessionVersion||0)+1;
    for(const [id,row] of Object.entries(st.sessions)) if(row.username===username) delete st.sessions[id];
    for(const d of Object.values(st.devices)) if(d.username===username) d.revoked=true;
    for(const r of Object.values(st.requests)) if(r.username===username) r.status='denied';
    saveUsers(s);event(req,'USER_SESSIONS_REVOKED',username);res.json({success:true});
  });
  router.get('/api/security/history',ownerSession,(req,res)=>{
    try {
      const filters={username:String(req.query.username||''),day:String(req.query.day||''),view:String(req.query.view||'security'),search:String(req.query.search||'')};
      history.dayRange(filters.day);
      if(!['security','files','changes','background','all'].includes(filters.view))return res.status(400).json({success:false,error:'Choose a valid history view.'});
      res.json({success:true,...history.page(logPath,filters,req.query.before),note:'Sign-ins & security excludes background image requests. All original requests remain under Files loaded or All events. Times use India time.'});
    }catch(error){res.status(400).json({success:false,error:error.message});}
  });
  router.get('/api/security/login-summary',ownerSession,async(req,res,next)=>{
    try{
      const username=String(req.query.username||'').trim(),day=String(req.query.day||'');
      if(!username)return res.status(400).json({success:false,error:'Choose an employee.'});
      history.dayRange(day);
      res.json({success:true,...await history.summary(logPath,loadUsers(),username,day)});
    }catch(error){if(/Choose/.test(error.message))return res.status(400).json({success:false,error:error.message});next(error);}
  });
  function middleware(req,res,next) {
    if(req.path.startsWith('/api/auth/') || req.path.startsWith('/api/security/') || req.path.startsWith('/api/admin/')) {
      res.setHeader('Cache-Control','no-store');
      if(!['GET','HEAD','OPTIONS'].includes(req.method)) {
        const origin=req.headers.origin;
        if(req.headers['sec-fetch-site']==='cross-site' || (origin && origin!==(process.env.PUBLIC_APP_ORIGIN||'https://sanki-ops.up.railway.app'))) return res.status(403).json({success:false,error:'Use this app directly to continue.'});
      }
    }
    res.on('finish',()=>{
      if(req.user && req.path.startsWith('/api/') && !req.path.startsWith('/api/security/') && !req.path.startsWith('/api/auth/') && (!['GET','HEAD','OPTIONS'].includes(req.method) || /export|download|\/photo\/|\/bank-statements\/file\//.test(req.path))) {
        try{event(req,'APP_ACTIVITY',req.user.username,{method:req.method,path:req.path.slice(0,300),status:res.statusCode,accountingAudit:req.securityAccountingEvents||[]});}catch(e){console.error('[security] activity log write failed');}
      }
    });next();
  }
  return {enabled,login,validSession,recoveryOnly,limited,event,middleware,state};
};
