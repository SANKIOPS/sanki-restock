'use strict';
const owner={username:'boss',roles:['owner']};
function approve(store,id){const detail=store.scripts.detail(owner,id);store.scripts.review({revision:store.revision(),fingerprint:detail.script.fingerprint,expectedUpdatedAt:detail.script.updatedAt,decision:'approved'},owner,id);}
// Positive handoff tests explicitly approve their synthetic scripts before shooting.
function withApprovedScripts(store){const save=store.scripts.save;store.scripts.save=(b,u,id)=>{const result=save(b,u,id),s=store.scripts.detail(owner,result.id).script;if(!s.used&&(!s.brief||s.briefStatus==='ready'))approve(store,result.id);return result;};return store;}
module.exports={approve,withApprovedScripts};
