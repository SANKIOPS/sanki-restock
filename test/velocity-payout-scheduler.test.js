'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('fs'),os=require('os'),path=require('path'),p=require('../modules/velocity-payout-sync');
test('payout polling is independent, singleton and respects persisted retry times',async()=>{
 const dir=fs.mkdtempSync(path.join(os.tmpdir(),'velocity-scheduler-')),file=path.join(dir,'payout.json'),timers=[],errors=[];let calls=0;
 try{
  const run=async()=>{calls++;fs.writeFileSync(file,JSON.stringify({nextAttemptAt:new Date(Date.now()+3600000).toISOString()}));};
  p.startScheduler({file,run,env:{VELOCITY_MCP_ACCESS_TOKEN:'test',VELOCITY_MCP_UID:'test'},onError:e=>errors.push(e.message),setTimeoutImpl:(fn,ms)=>{timers.push({fn,ms});return 1;},setIntervalImpl:(fn,ms)=>{timers.push({fn,ms});return 2;}});
  assert.deepEqual(timers.map(t=>t.ms),[45000,60000]);await timers[0].fn();await timers[1].fn();assert.equal(calls,1);assert.equal(p.status(file).automaticSyncEnabled,true);assert.ok(p.status(file).lastSchedulerCheck);p.startScheduler({});assert.equal(timers.length,2);assert.equal(errors.length,0);
  const server=fs.readFileSync(path.join(__dirname,'../server.js'),'utf8');assert.match(server,/startVelocityPayoutSync\(\);\s*require\('\.\/modules\/orders'\)\.startGoKwikSync\(\);\s*if\(providerPollersEnabled\)/);
 }finally{fs.rmSync(dir,{recursive:true,force:true});}
});
