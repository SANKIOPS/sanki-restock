'use strict';
const crypto=require('crypto');
const fingerprint=s=>crypto.createHash('sha256').update(JSON.stringify(Object.fromEntries(['title','accounts','type','script','scenes','characters','brief','videographer','models','castMembers','productIds','productsShown','editor','creatorName','creatorPhone'].map(k=>[k,s[k]??null])))).digest('hex');
const approved=s=>s.scriptReviewStatus==='approved'&&s.scriptApprovedFingerprint===fingerprint(s);
const status=s=>approved(s)?'approved':s.scriptReviewStatus==='approved'?'submitted':s.scriptReviewStatus||(s.brief&&s.briefStatus!=='ready'?'draft':'submitted');
const candidate=s=>!s.deleted&&!s.used&&s.shootStatus!=='done'&&!s.contentId&&(!s.brief||s.briefStatus==='ready'||approved(s))&&!['draft','rejected'].includes(status(s));
// Preserve shoots already under way before script approval was introduced.
const canShoot=s=>approved(s)||!s.scriptReviewStatus&&['shooting','done'].includes(s.shootStatus);
module.exports={fingerprint,approved,status,candidate,canShoot};
