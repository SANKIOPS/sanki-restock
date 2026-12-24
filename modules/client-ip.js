'use strict';
const net=require('net');
const ipaddr=require('ipaddr.js');
function normalize(value){
 if(typeof value!=='string')return null;
 const s=value.trim();if(s.includes('%')||!net.isIP(s))return null;
 try{return ipaddr.process(s).toString();}catch{return null;}
}
function publicIp(value){
 const ip=normalize(value);if(!ip)return false;
 try{return ipaddr.parse(ip).range()==='unicast';}catch{return false;}
}
// Railway overwrites forwarding information on public HTTPS ingress. This mode is
// an explicit operator-reviewed boundary, not a signature on HTTP headers. It is
// valid only while this environment has no untrusted private callers/TCP ingress.
function resolve(req,env=process.env){
 const header=name=>typeof req.headers?.[name]==='string'?req.headers[name].trim():'';
 const socket=normalize(req.socket?.remoteAddress)||normalize(req.ip)||'unknown';
 const mode=env.SECURITY_CLIENT_IP_SOURCE||'';
 if(mode==='railway-http-edge'){
  const candidate=normalize(header('x-real-ip'));
  const scopeKeys=['PROJECT','SERVICE','ENVIRONMENT'];
  const scopeMatches=scopeKeys.every(k=>env['SECURITY_RAILWAY_'+k+'_ID']&&env['SECURITY_RAILWAY_'+k+'_ID']===env['RAILWAY_'+k+'_ID']);
  let expectedHost='';try{expectedHost=new URL(env.PUBLIC_APP_ORIGIN||'https://sanki-ops.up.railway.app').host.toLowerCase();}catch{}
  const checks={scopeMatches,confirmed:env.SECURITY_RAILWAY_EDGE_CONFIRMED==='true',https:header('x-forwarded-proto').toLowerCase()==='https',host:!!expectedHost&&header('x-forwarded-host').toLowerCase()===expectedHost,
   edgeMarker:!!header('x-railway-edge')&&header('x-railway-edge').length<=128&&!header('x-railway-edge').includes(','),requestId:!!header('x-railway-request-id')&&header('x-railway-request-id').length<=160&&!header('x-railway-request-id').includes(','),publicIp:publicIp(candidate)};
  const verified=Object.values(checks).every(Boolean);
  return {ip:verified?candidate:socket,verified,source:verified?'railway-http-edge':'unverified',candidate,checks,reason:verified?'reviewed_railway_https_ingress':Object.entries(checks).filter(([,ok])=>!ok).map(([k])=>k).join(',')};
 }
 if(mode)return {ip:socket,verified:false,source:'unverified',reason:'unsupported_ip_source'};
 // Retain the pre-existing explicitly configured proxy option for established
 // installations and isolated fixtures. Never turn on trust-all forwarding.
 const proxy=String(env.SECURITY_TRUST_PROXY||'');
 const ip=normalize(req.ip)||socket;
 const bounded=!!proxy&&!/(?:0\.0\.0\.0\/0|::\/0|^true$)/i.test(proxy);
 const legacyPublic=!!net.isIP(ip)&&!/^(?:0\.|10\.|127\.|169\.254\.|192\.168\.|172\.(?:1[6-9]|2\d|3[01])\.|100\.(?:6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.|::1$|f[cd][0-9a-f]{2}:|fe[89ab][0-9a-f]:)/i.test(ip);
 return {ip,verified:bounded&&legacyPublic,source:bounded&&legacyPublic?'trusted-proxy':'unverified',reason:bounded&&legacyPublic?'configured_proxy':'proxy_not_verified'};
}
module.exports={normalize,publicIp,resolve};
