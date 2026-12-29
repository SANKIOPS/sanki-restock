'use strict';
const fail=(message,status=400)=>{throw Object.assign(Error(message),{status});};
function context(s,item){
 const task=(s.poas||[]).find(t=>t.id===item.poaId);
 const script=(s.scripts||[]).find(x=>x.id===item.scriptId||x.contentId===item.id||task?.scriptId&&x.id===task.scriptId);
 const source=script||(item.scriptSnapshot?{...item.scriptSnapshot,id:item.scriptId,shootStatus:'done',contentId:item.id}:null);
 const post=source?(s.staticPosts||[]).find(p=>p.sourceScriptId===source.id||source.picturesPostId&&p.id===source.picturesPostId):null;
 return {script:source,post,picturesNeeded:source?.brief?.picturesNeeded===true};
}
function info(s,item){const {script,post,picturesNeeded}=context(s,item);return {picturesNeeded,photosUrl:post?post.rawUrl||'':script?.photosUrl||'',picturesPostId:post?.id||''};}
function link(value){const v=String(value??'').trim();if(!v)return '';if(v.length>2000)fail('Photos / carousel link is too long.');try{const u=new URL(v);if(!['http:','https:'].includes(u.protocol)||u.username||u.password)throw Error();return u.href;}catch{fail('Use a complete http or https photos / carousel link.');}}
function sync(s,item,b,u){
 if(b.rawUrl===undefined&&b.photosUrl===undefined)return;
 const {script,post,picturesNeeded}=context(s,item);if(!script)return;
 const existing=post?post.rawUrl||'':script.photosUrl||'';
 if(b.expectedPhotosUrl!==undefined&&b.expectedPhotosUrl!==existing)fail('The photos / carousel link changed. Reopen the links and review it.',409);
 const photosUrl=link(b.photosUrl===undefined?existing:b.photosUrl);
 if(picturesNeeded&&item.rawUrl&&!photosUrl)fail('Add the photos / carousel link before saving the raw video link.');
 if(picturesNeeded&&post?.archived)fail('Restore the linked photos post before saving these links.');
 script.rawUrl=item.rawUrl||'';script.photosUrl=photosUrl;
 script.updatedBy=u.username;script.updatedAt=new Date().toISOString();
 require('./content-static-posts').ensureScriptPictures(s,script,item,u,true);
}
module.exports={context,info,sync};
