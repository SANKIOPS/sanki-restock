'use strict';
// Existing posting/date tests use explicitly owner-approved fixtures.
const owner={username:'boss',roles:['owner']},w=require('../public/content-workflow');
function approveFixture(store,id){const i=store.load().items.find(i=>i.id===id);if(i?.finalUrl&&!w.needsCorrection(i)&&!i.reviewStatus)store.decemberPlan.review({revision:store.revision(),decision:'approved',finalUrl:i.finalUrl},owner,id);}
function saveFixture(store,b,u,id){const old=store.load().items.find(i=>i.id===id),merged={...old,...b},posted=b.postingStatus==='posted'||Object.values(b.postingByAccount||{}).includes('posted');if(posted&&merged.finalUrl&&!w.needsCorrection(merged)&&!old?.reviewStatus){if(!old||b.finalUrl&&b.finalUrl!==old.finalUrl){const staged={...b};delete staged.postingStatus;delete staged.postingByAccount;const saved=store.save({...staged,revision:store.revision()},u,id);id=saved.id;}approveFixture(store,id);b={...b,revision:store.revision()};}return store.save(b,u,id);}
function publishFixture(store,b,u){approveFixture(store,b.contentId);return store.publish({...b,revision:store.revision()},u);}
function markFixturePosted(store,b,u){const id=store.load().items.find(i=>i.entryNumber===Number(b.contentNumber))?.id;approveFixture(store,id);return store.postingCalendar.markPosted({...b,revision:store.revision()},u);}
module.exports={saveFixture,publishFixture,markFixturePosted};
