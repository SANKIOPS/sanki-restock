'use strict';
function canReview(user){const roles=user?.roles||[user?.role];return roles.includes('owner')||roles.includes('image_reviewer');}
function canAccess(user,path,method='GET'){
 const roles=user?.roles||[user?.role];if(roles.includes('owner'))return true;if(!roles.includes('image_reviewer'))return false;
 if(method==='GET'&&/^\/api\/image-review\/originals\/[^/]+\/(front|back|detail)$/.test(path))return true;
 if(method==='GET')return path==='/api/image-review/catalogue'||/^\/api\/image-review\/items\/[^/]+$/.test(path)||/^\/api\/image-review\/files\/[^/]+$/.test(path);
 if(method==='PATCH')return /^\/api\/image-review\/items\/[^/]+$/.test(path);
 if(method==='POST')return path==='/api/image-review/sync'||/^\/api\/image-review\/items\/[^/]+\/(photos|queue|revise)$/.test(path);
 return false;
}
function canReviewPurchase(user){
 const prashant=String(user?.username||'').trim().toLowerCase()==='prashant';
 return prashant||(user?.roles||[user?.role]).some(r=>['owner','admin','procurement','inventory','image_reviewer'].includes(r));
}
function canAccessPurchase(user,path,method='GET'){if(!canReviewPurchase(user))return false;return canAccess((user?.roles||[user?.role]).includes('owner')?user:{roles:['image_reviewer']},path.replace('/api/purchase-image-review','/api/image-review'),method);}
module.exports={canReview,canAccess,canReviewPurchase,canAccessPurchase};
